//! XPath 1.0, <https://www.w3.org/TR/1999/REC-xpath-19991116/>, as Spark evaluates it through
//! Java's `javax.xml.xpath`. The documents have no namespaces: a name matches whatever the prefix
//! of the element (but see [`is_one_walk`]), a name with a prefix nothing, and `lang()` is false.

use std::borrow::Cow;

use datafusion_common::{DataFusionError, Result, exec_datafusion_err};

use super::document::{Document, NodeKind, is_space};

/// How many operators, parentheses, functions, steps and predicates a query may have, and how deep
/// they may be in each other, as their evaluation is recursive.
const MAX_PARTS: usize = 500;
const MAX_DEPTH: usize = 50;

/// A compiled expression.
#[derive(Debug)]
pub(crate) struct Query(Expr);

#[derive(Debug)]
enum Expr {
    Literal(String),
    Number(f64),
    Negate(Box<Expr>),
    Or(Box<Expr>, Box<Expr>),
    And(Box<Expr>, Box<Expr>),
    Compare(Comparison, Box<Expr>, Box<Expr>),
    Arithmetic(Arithmetic, Box<Expr>, Box<Expr>),
    Union(Box<Expr>, Box<Expr>),
    Path(Start, Vec<Step>),
    Call(Function, Vec<Expr>),
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Comparison {
    Equal,
    NotEqual,
    Less,
    LessOrEqual,
    Greater,
    GreaterOrEqual,
}

#[derive(Debug, Clone, Copy)]
enum Arithmetic {
    Add,
    Subtract,
    Multiply,
    Divide,
    Modulo,
}

/// Where a path starts.
#[derive(Debug)]
enum Start {
    Document,
    Context,
    /// The nodes of an expression that match the predicates.
    Nodes(Box<Expr>, Vec<Expr>),
}

#[derive(Debug)]
struct Step {
    axis: Axis,
    test: Test,
    predicates: Vec<Expr>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Axis {
    Ancestor,
    AncestorOrSelf,
    Attribute,
    Child,
    Descendant,
    DescendantOrSelf,
    Following,
    FollowingSibling,
    Parent,
    Preceding,
    PrecedingSibling,
    This,
}

#[derive(Debug)]
enum Test {
    /// `node()`
    Any,
    /// `*`, any element, or any attribute of the attribute axis.
    AnyName,
    Name(String),
    /// A name that elements with a prefix do not have, see [`is_one_walk`].
    NameWithoutPrefix(String),
    /// A name with a prefix, which no namespace is known for.
    Nothing,
    Text,
    /// A text that is not only made of CDATA sections, see [`is_one_walk`].
    TextNotOnlyCdata,
    Comment,
    Instruction(Option<String>),
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Function {
    Boolean,
    Ceiling,
    Concat,
    Contains,
    Count,
    False,
    Floor,
    Id,
    Lang,
    Last,
    LocalName,
    Name,
    NamespaceUri,
    NormalizeSpace,
    Not,
    Number,
    Position,
    Round,
    StartsWith,
    String,
    StringLength,
    Substring,
    SubstringAfter,
    SubstringBefore,
    Sum,
    Translate,
    True,
}

impl Function {
    /// The function of a name, with the least and the greatest number of its arguments.
    fn find(name: &str) -> Option<(Self, usize, usize)> {
        Some(match name {
            "boolean" => (Self::Boolean, 1, 1),
            "ceiling" => (Self::Ceiling, 1, 1),
            "concat" => (Self::Concat, 2, usize::MAX),
            "contains" => (Self::Contains, 2, 2),
            "count" => (Self::Count, 1, 1),
            "false" => (Self::False, 0, 0),
            "floor" => (Self::Floor, 1, 1),
            "id" => (Self::Id, 1, 1),
            "lang" => (Self::Lang, 1, 1),
            "last" => (Self::Last, 0, 0),
            "local-name" => (Self::LocalName, 0, 1),
            "name" => (Self::Name, 0, 1),
            "namespace-uri" => (Self::NamespaceUri, 0, 1),
            "normalize-space" => (Self::NormalizeSpace, 0, 1),
            "not" => (Self::Not, 1, 1),
            "number" => (Self::Number, 0, 1),
            "position" => (Self::Position, 0, 0),
            "round" => (Self::Round, 1, 1),
            "starts-with" => (Self::StartsWith, 2, 2),
            "string" => (Self::String, 0, 1),
            "string-length" => (Self::StringLength, 0, 1),
            "substring" => (Self::Substring, 2, 3),
            "substring-after" => (Self::SubstringAfter, 2, 2),
            "substring-before" => (Self::SubstringBefore, 2, 2),
            "sum" => (Self::Sum, 1, 1),
            "translate" => (Self::Translate, 3, 3),
            "true" => (Self::True, 0, 0),
            _ => return None,
        })
    }

    fn takes_nodes(self) -> bool {
        matches!(
            self,
            Self::Count | Self::LocalName | Self::Name | Self::NamespaceUri | Self::Sum
        )
    }
}

impl Expr {
    fn returns_nodes(&self) -> bool {
        matches!(
            self,
            Self::Path(..) | Self::Union(..) | Self::Call(Function::Id, _)
        )
    }
}

/// The value of an expression.
#[derive(Debug)]
pub(crate) enum Value<'d> {
    /// The numbers of nodes in document order.
    Nodes(Vec<usize>),
    Boolean(bool),
    Number(f64),
    String(Cow<'d, str>),
}

impl<'d> Value<'d> {
    pub(crate) fn into_string(self, document: &'d Document<'_>) -> Cow<'d, str> {
        match self {
            Self::Nodes(nodes) => match nodes.first() {
                Some(node) => document.string_value(*node),
                None => Cow::Borrowed(""),
            },
            Self::Boolean(value) => Cow::Borrowed(if value { "true" } else { "false" }),
            Self::Number(value) => number_to_string(value),
            Self::String(value) => value,
        }
    }

    pub(crate) fn into_number(self, document: &'d Document<'_>) -> f64 {
        match self {
            Self::Number(value) => value,
            Self::Boolean(value) => f64::from(u8::from(value)),
            value => string_to_number(&value.into_string(document)),
        }
    }

    pub(crate) fn into_boolean(self) -> bool {
        match self {
            Self::Nodes(nodes) => !nodes.is_empty(),
            Self::Boolean(value) => value,
            Self::Number(value) => value != 0.0 && !value.is_nan(),
            Self::String(value) => !value.is_empty(),
        }
    }
}

fn number_to_string(value: f64) -> Cow<'static, str> {
    if value.is_infinite() {
        Cow::Borrowed(if value > 0.0 { "Infinity" } else { "-Infinity" })
    } else if value == 0.0 {
        Cow::Borrowed("0")
    } else {
        Cow::Owned(value.to_string())
    }
}

/// The number that a string is, without a plus sign or an exponent, or NaN.
fn string_to_number(value: &str) -> f64 {
    let value = value.trim_matches(is_space);
    let digits = value.strip_prefix('-').unwrap_or(value);
    match digits.bytes().all(|x| x.is_ascii_digit() || x == b'.') {
        true => value.parse().unwrap_or(f64::NAN),
        false => f64::NAN,
    }
}

/// The node that an expression is evaluated for, and its place among those of a step.
#[derive(Clone, Copy)]
struct Context {
    node: usize,
    position: usize,
    size: usize,
}

impl Query {
    pub(crate) fn compile(text: &str) -> Result<Self> {
        let mut parser = Parser {
            text,
            position: 0,
            parts: 0,
            depth: 0,
        };
        let expr = parser.expr()?;
        parser.skip_space();
        match parser.rest().is_empty() {
            true => Ok(Self(expr)),
            false => Err(parser.error("an operator or the end")),
        }
    }

    pub(crate) fn evaluate<'d>(&'d self, document: &'d Document<'_>) -> Value<'d> {
        let evaluation = Evaluation { document };
        let context = Context {
            node: Document::ROOT,
            position: 1,
            size: 1,
        };
        evaluation.expr(&self.0, context)
    }
}

struct Evaluation<'d, 'a> {
    document: &'d Document<'a>,
}

impl<'d> Evaluation<'d, '_> {
    fn expr(&self, expr: &'d Expr, context: Context) -> Value<'d> {
        match expr {
            Expr::Literal(value) => Value::String(Cow::Borrowed(value)),
            Expr::Number(value) => Value::Number(*value),
            Expr::Negate(value) => Value::Number(-self.number(value, context)),
            Expr::Or(left, right) => {
                Value::Boolean(self.boolean(left, context) || self.boolean(right, context))
            }
            Expr::And(left, right) => {
                Value::Boolean(self.boolean(left, context) && self.boolean(right, context))
            }
            Expr::Compare(comparison, left, right) => {
                let (left, right) = (self.expr(left, context), self.expr(right, context));
                Value::Boolean(self.compare(*comparison, left, right))
            }
            Expr::Arithmetic(operator, left, right) => {
                let (left, right) = (self.number(left, context), self.number(right, context));
                Value::Number(match operator {
                    Arithmetic::Add => left + right,
                    Arithmetic::Subtract => left - right,
                    Arithmetic::Multiply => left * right,
                    Arithmetic::Divide => left / right,
                    Arithmetic::Modulo => left % right,
                })
            }
            Expr::Union(left, right) => {
                let mut nodes = self.nodes(left, context);
                nodes.extend(self.nodes(right, context));
                sort(&mut nodes);
                Value::Nodes(nodes)
            }
            Expr::Path(start, steps) => {
                let mut nodes = match start {
                    Start::Document => vec![Document::ROOT],
                    Start::Context => vec![context.node],
                    Start::Nodes(expr, predicates) => {
                        let mut nodes = self.nodes(expr, context);
                        self.filter(&mut nodes, 0, predicates);
                        nodes
                    }
                };
                for step in steps {
                    nodes = self.step(step, &nodes);
                }
                Value::Nodes(nodes)
            }
            Expr::Call(function, arguments) => self.call(*function, arguments, context),
        }
    }

    fn nodes(&self, expr: &'d Expr, context: Context) -> Vec<usize> {
        match self.expr(expr, context) {
            Value::Nodes(nodes) => nodes,
            // The parser takes only expressions that return nodes where nodes are needed.
            _ => vec![],
        }
    }

    fn boolean(&self, expr: &'d Expr, context: Context) -> bool {
        self.expr(expr, context).into_boolean()
    }

    fn number(&self, expr: &'d Expr, context: Context) -> f64 {
        self.expr(expr, context).into_number(self.document)
    }

    fn string(&self, expr: &'d Expr, context: Context) -> Cow<'d, str> {
        self.expr(expr, context).into_string(self.document)
    }

    /// The nodes that a step leads to from `nodes`.
    fn step(&self, step: &'d Step, nodes: &[usize]) -> Vec<usize> {
        let mut found = Vec::new();
        for node in nodes {
            let start = found.len();
            self.for_each_on_axis(step.axis, *node, |node| {
                if self.matches(&step.test, step.axis, node) {
                    found.push(node);
                }
            });
            self.filter(&mut found, start, &step.predicates);
        }
        sort(&mut found);
        found
    }

    /// Calls `f` with the nodes of an axis, the nearest first.
    fn for_each_on_axis(&self, axis: Axis, node: usize, mut f: impl FnMut(usize)) {
        let document = self.document;
        let is_attribute = |node: &usize| document.kind(*node) == NodeKind::Attribute;
        let parents = |node| std::iter::successors(node, |node| document.parent(*node));
        match axis {
            Axis::This => f(node),
            Axis::Child => document.children(node).for_each(f),
            Axis::Attribute => document.attributes(node).for_each(f),
            Axis::Parent => document.parent(node).into_iter().for_each(f),
            Axis::Ancestor => parents(document.parent(node)).for_each(f),
            Axis::AncestorOrSelf => parents(Some(node)).for_each(f),
            Axis::Descendant | Axis::DescendantOrSelf => {
                if axis == Axis::DescendantOrSelf {
                    f(node);
                }
                (node + 1..document.end(node))
                    .filter(|x| !is_attribute(x))
                    .for_each(f);
            }
            Axis::Following => (document.end(node)..document.len())
                .filter(|x| !is_attribute(x))
                .for_each(f),
            Axis::FollowingSibling => document.following_siblings(node).for_each(f),
            Axis::Preceding => (0..node)
                .rev()
                .filter(|x| document.end(*x) <= node && !is_attribute(x))
                .for_each(f),
            Axis::PrecedingSibling => {
                if let Some(parent) = document.parent(node)
                    && !is_attribute(&node)
                {
                    let siblings = document.children(parent).take_while(|x| *x < node);
                    siblings.collect::<Vec<_>>().into_iter().rev().for_each(f);
                }
            }
        }
    }

    fn matches(&self, test: &Test, axis: Axis, node: usize) -> bool {
        let kind = self.document.kind(node);
        let has_name = match axis {
            Axis::Attribute => kind == NodeKind::Attribute,
            _ => kind == NodeKind::Element,
        };
        match test {
            Test::Any => true,
            Test::AnyName => has_name,
            Test::Name(name) => has_name && self.document.local_name(node) == name,
            Test::NameWithoutPrefix(name) => has_name && self.document.name(node) == name,
            Test::Nothing => false,
            Test::Text => kind == NodeKind::Text,
            Test::TextNotOnlyCdata => kind == NodeKind::Text && !self.document.is_only_cdata(node),
            Test::Comment => kind == NodeKind::Comment,
            Test::Instruction(target) => {
                kind == NodeKind::Instruction
                    && target
                        .as_ref()
                        .is_none_or(|target| self.document.name(node) == target)
            }
        }
    }

    /// Keeps the nodes from the one at `start` that match all predicates.
    fn filter(&self, nodes: &mut Vec<usize>, start: usize, predicates: &'d [Expr]) {
        for predicate in predicates {
            let size = nodes.len() - start;
            let mut kept = start;
            for position in 1..=size {
                let node = nodes[start + position - 1];
                let context = Context {
                    node,
                    position,
                    size,
                };
                let matches = match self.expr(predicate, context) {
                    // Java drops the fraction of the number.
                    Value::Number(number) => number as usize == position,
                    value => value.into_boolean(),
                };
                if matches {
                    nodes[kept] = node;
                    kept += 1;
                }
            }
            nodes.truncate(kept);
        }
    }

    fn compare(&self, comparison: Comparison, left: Value<'d>, right: Value<'d>) -> bool {
        use Comparison::*;

        let document = self.document;
        let numbers = |left: f64, right: f64| match comparison {
            Equal => left == right,
            NotEqual => left != right,
            Less => left < right,
            LessOrEqual => left <= right,
            Greater => left > right,
            GreaterOrEqual => left >= right,
        };
        let strings = |left: &str, right: &str| match comparison {
            Equal => left == right,
            NotEqual => left != right,
            _ => numbers(string_to_number(left), string_to_number(right)),
        };
        let booleans = |left, right| numbers(f64::from(u8::from(left)), f64::from(u8::from(right)));
        match (left, right) {
            (left @ Value::Boolean(_), right @ Value::Nodes(_))
            | (left @ Value::Nodes(_), right @ Value::Boolean(_)) => {
                booleans(left.into_boolean(), right.into_boolean())
            }
            // A comparison with nodes is true if it is for any of them.
            (Value::Nodes(left), Value::Nodes(right)) => {
                let right = right
                    .into_iter()
                    .map(|node| document.string_value(node))
                    .collect::<Vec<_>>();
                left.into_iter().any(|node| {
                    let left = document.string_value(node);
                    right.iter().any(|right| strings(&left, right))
                })
            }
            (Value::Nodes(nodes), Value::Number(right)) => nodes
                .into_iter()
                .any(|node| numbers(string_to_number(&document.string_value(node)), right)),
            (Value::Number(left), Value::Nodes(nodes)) => nodes
                .into_iter()
                .any(|node| numbers(left, string_to_number(&document.string_value(node)))),
            (Value::Nodes(nodes), Value::String(right)) => nodes
                .into_iter()
                .any(|node| strings(&document.string_value(node), &right)),
            (Value::String(left), Value::Nodes(nodes)) => nodes
                .into_iter()
                .any(|node| strings(&left, &document.string_value(node))),
            (left @ Value::Boolean(_), right) | (left, right @ Value::Boolean(_))
                if matches!(comparison, Equal | NotEqual) =>
            {
                booleans(left.into_boolean(), right.into_boolean())
            }
            (Value::String(left), Value::String(right)) => strings(&left, &right),
            (left, right) => numbers(left.into_number(document), right.into_number(document)),
        }
    }

    fn call(&self, function: Function, arguments: &'d [Expr], context: Context) -> Value<'d> {
        let string = |i: usize| self.string(&arguments[i], context);
        let number = |i: usize| self.number(&arguments[i], context);
        let boolean = |i: usize| self.boolean(&arguments[i], context);
        let first_node = || self.nodes(&arguments[0], context).first().copied();
        match function {
            Function::Boolean => Value::Boolean(boolean(0)),
            Function::Not => Value::Boolean(!boolean(0)),
            Function::True => Value::Boolean(true),
            // The attribute `xml:lang` counts only with its namespace.
            Function::False | Function::Lang => Value::Boolean(false),
            Function::Id => Value::Nodes(vec![]),
            Function::Count => Value::Number(self.nodes(&arguments[0], context).len() as f64),
            Function::Last => Value::Number(context.size as f64),
            Function::Position => Value::Number(context.position as f64),
            Function::Name => {
                let name = first_node().map(|node| self.document.name(node));
                Value::String(Cow::Borrowed(name.unwrap_or_default()))
            }
            Function::LocalName => {
                let name = first_node().map(|node| self.document.local_name(node));
                Value::String(Cow::Borrowed(name.unwrap_or_default()))
            }
            Function::NamespaceUri => Value::String(Cow::Borrowed("")),
            Function::Number => Value::Number(number(0)),
            Function::Sum => Value::Number(
                self.nodes(&arguments[0], context)
                    .into_iter()
                    .map(|node| string_to_number(&self.document.string_value(node)))
                    .sum(),
            ),
            Function::Floor => Value::Number(number(0).floor()),
            Function::Ceiling => Value::Number(number(0).ceil()),
            Function::Round => Value::Number(round(number(0))),
            Function::String => Value::String(string(0)),
            Function::Concat => {
                let mut value = String::new();
                for argument in arguments {
                    value.push_str(&self.string(argument, context));
                }
                Value::String(Cow::Owned(value))
            }
            Function::StartsWith => Value::Boolean(string(0).starts_with(string(1).as_ref())),
            Function::Contains => Value::Boolean(string(0).contains(string(1).as_ref())),
            Function::SubstringBefore => {
                let text = string(0);
                let before = text
                    .split_once(string(1).as_ref())
                    .map(|(before, _)| before);
                Value::String(Cow::Owned(before.unwrap_or_default().to_string()))
            }
            Function::SubstringAfter => {
                let text = string(0);
                let after = text.split_once(string(1).as_ref()).map(|(_, after)| after);
                Value::String(Cow::Owned(after.unwrap_or_default().to_string()))
            }
            Function::Substring => {
                let start = round(number(1));
                let end = match arguments.len() {
                    2 => f64::INFINITY,
                    _ => start + round(number(2)),
                };
                Value::String(Cow::Owned(substring(&string(0), start, end)))
            }
            Function::StringLength => Value::Number(string(0).encode_utf16().count() as f64),
            Function::NormalizeSpace => {
                let text = string(0);
                let words = text.split(is_space).filter(|word| !word.is_empty());
                Value::String(Cow::Owned(words.collect::<Vec<_>>().join(" ")))
            }
            Function::Translate => {
                let (text, from, to) = (string(0), string(1), string(2));
                let translated =
                    text.chars()
                        .filter_map(|c| match from.chars().position(|from| from == c) {
                            Some(position) => to.chars().nth(position),
                            None => Some(c),
                        });
                Value::String(Cow::Owned(translated.collect()))
            }
        }
    }
}

/// Puts nodes in document order, each once.
fn sort(nodes: &mut Vec<usize>) {
    if !nodes.is_sorted_by(|a, b| a < b) {
        nodes.sort_unstable();
        nodes.dedup();
    }
}

/// The nearest integer, the greater one of two.
fn round(value: f64) -> f64 {
    (value + 0.5).floor()
}

/// The characters whose positions, in UTF-16 from 1, are from `start` and before `end`.
fn substring(text: &str, start: f64, end: f64) -> String {
    let mut position = 1;
    text.chars()
        .filter(|c| {
            let at = position as f64;
            position += c.len_utf16();
            at >= start && at < end
        })
        .collect()
}

struct Parser<'q> {
    text: &'q str,
    position: usize,
    parts: usize,
    depth: usize,
}

impl<'q> Parser<'q> {
    fn rest(&self) -> &'q str {
        &self.text[self.position..]
    }

    fn error(&self, expected: &str) -> DataFusionError {
        exec_datafusion_err!("expected {expected} at \"{}\"", self.rest())
    }

    fn skip_space(&mut self) {
        self.position = self.text.len() - self.rest().trim_start_matches(is_space).len();
    }

    /// Whether `token` comes next, and moves behind it.
    fn take(&mut self, token: &str) -> bool {
        self.skip_space();
        let found = self.rest().starts_with(token);
        if found {
            self.position += token.len();
        }
        found
    }

    fn require(&mut self, token: &str) -> Result<()> {
        match self.take(token) {
            true => Ok(()),
            false => Err(self.error(&format!("\"{token}\""))),
        }
    }

    /// The name that comes next, without a prefix.
    fn peek_name(&mut self) -> Option<&'q str> {
        self.skip_space();
        let rest = self.rest();
        let starts_name = |c: char| c.is_alphabetic() || c == '_';
        let is_in_name = |c: char| {
            c.is_alphanumeric() || matches!(c, '_' | '-' | '.' | '\u{b7}') || c >= '\u{300}'
        };
        rest.starts_with(starts_name).then(|| {
            let end = rest.find(|c| !is_in_name(c)).unwrap_or(rest.len());
            &rest[..end]
        })
    }

    /// Whether the operator `name` comes next, and moves behind it.
    fn take_operator(&mut self, name: &str) -> bool {
        let found = self.peek_name() == Some(name);
        if found {
            self.position += name.len();
        }
        found
    }

    fn count_part(&mut self) -> Result<()> {
        self.parts += 1;
        match self.parts > MAX_PARTS {
            true => Err(exec_datafusion_err!("it has more than {MAX_PARTS} parts")),
            false => Ok(()),
        }
    }

    fn expr(&mut self) -> Result<Expr> {
        self.count_part()?;
        if self.depth == MAX_DEPTH {
            return Err(exec_datafusion_err!(
                "it has more than {MAX_DEPTH} levels of parentheses and predicates"
            ));
        }
        self.depth += 1;
        let mut expr = self.and()?;
        while self.take_operator("or") {
            self.count_part()?;
            expr = Expr::Or(Box::new(expr), Box::new(self.and()?));
        }
        self.depth -= 1;
        Ok(expr)
    }

    fn and(&mut self) -> Result<Expr> {
        let mut expr = self.equality()?;
        while self.take_operator("and") {
            self.count_part()?;
            expr = Expr::And(Box::new(expr), Box::new(self.equality()?));
        }
        Ok(expr)
    }

    fn equality(&mut self) -> Result<Expr> {
        let mut expr = self.relation()?;
        loop {
            let comparison = if self.take("=") {
                Comparison::Equal
            } else if self.take("!=") {
                Comparison::NotEqual
            } else {
                return Ok(expr);
            };
            self.count_part()?;
            expr = Expr::Compare(comparison, Box::new(expr), Box::new(self.relation()?));
        }
    }

    fn relation(&mut self) -> Result<Expr> {
        let mut expr = self.sum()?;
        loop {
            let comparison = if self.take("<=") {
                Comparison::LessOrEqual
            } else if self.take("<") {
                Comparison::Less
            } else if self.take(">=") {
                Comparison::GreaterOrEqual
            } else if self.take(">") {
                Comparison::Greater
            } else {
                return Ok(expr);
            };
            self.count_part()?;
            expr = Expr::Compare(comparison, Box::new(expr), Box::new(self.sum()?));
        }
    }

    fn sum(&mut self) -> Result<Expr> {
        let mut expr = self.product()?;
        loop {
            let operator = if self.take("+") {
                Arithmetic::Add
            } else if self.take("-") {
                Arithmetic::Subtract
            } else {
                return Ok(expr);
            };
            self.count_part()?;
            expr = Expr::Arithmetic(operator, Box::new(expr), Box::new(self.product()?));
        }
    }

    fn product(&mut self) -> Result<Expr> {
        let mut expr = self.negation()?;
        loop {
            let operator = if self.take("*") {
                Arithmetic::Multiply
            } else if self.take_operator("div") {
                Arithmetic::Divide
            } else if self.take_operator("mod") {
                Arithmetic::Modulo
            } else {
                return Ok(expr);
            };
            self.count_part()?;
            expr = Expr::Arithmetic(operator, Box::new(expr), Box::new(self.negation()?));
        }
    }

    fn negation(&mut self) -> Result<Expr> {
        match self.take("-") {
            true => Ok(Expr::Negate(Box::new(self.union()?))),
            false => self.union(),
        }
    }

    fn union(&mut self) -> Result<Expr> {
        let mut expr = self.path()?;
        while self.take("|") {
            self.count_part()?;
            let right = self.path()?;
            if !expr.returns_nodes() || !right.returns_nodes() {
                return Err(exec_datafusion_err!("\"|\" takes only nodes"));
            }
            expr = Expr::Union(Box::new(expr), Box::new(right));
        }
        Ok(expr)
    }

    fn path(&mut self) -> Result<Expr> {
        let Some(expr) = self.primary()? else {
            return self.location_path();
        };
        let predicates = self.predicates()?;
        let mut steps = vec![];
        self.steps_after(&mut steps)?;
        if predicates.is_empty() && steps.is_empty() {
            return Ok(expr);
        }
        match expr.returns_nodes() {
            true => Ok(path(Start::Nodes(Box::new(expr), predicates), steps)),
            false => Err(exec_datafusion_err!(
                "a path starts with a value, not nodes"
            )),
        }
    }

    /// An expression in parentheses, a literal, a number or the call of a function.
    fn primary(&mut self) -> Result<Option<Expr>> {
        if self.take("(") {
            let expr = self.expr()?;
            self.require(")")?;
            return Ok(Some(expr));
        }
        for quote in ["'", "\""] {
            if self.take(quote) {
                let (literal, _) = self
                    .rest()
                    .split_once(quote)
                    .ok_or_else(|| self.error("the end of the string"))?;
                self.position += literal.len() + quote.len();
                return Ok(Some(Expr::Literal(literal.to_string())));
            }
        }
        let rest = self.rest();
        let is_digit = |c: char| c.is_ascii_digit();
        if rest.strip_prefix('.').unwrap_or(rest).starts_with(is_digit) {
            let digits = |text: &str| text.len() - text.trim_start_matches(is_digit).len();
            let mut end = digits(rest);
            if rest[end..].starts_with('.') {
                end += 1 + digits(&rest[end + 1..]);
            }
            self.position += end;
            return Ok(Some(Expr::Number(string_to_number(&rest[..end]))));
        }
        let Some(name) = self.peek_name() else {
            return Ok(None);
        };
        let is_test = matches!(name, "comment" | "node" | "processing-instruction" | "text");
        let after = rest[name.len()..].trim_start_matches(is_space);
        if is_test || !after.starts_with('(') {
            return Ok(None);
        }
        self.call(name).map(Some)
    }

    fn call(&mut self, name: &str) -> Result<Expr> {
        let (function, least, most) = Function::find(name)
            .ok_or_else(|| exec_datafusion_err!("the function \"{name}\" is not known"))?;
        self.position += name.len();
        self.require("(")?;
        let mut arguments = vec![];
        if !self.take(")") {
            loop {
                arguments.push(self.expr()?);
                if !self.take(",") {
                    break;
                }
            }
            self.require(")")?;
        }
        if arguments.len() < least || arguments.len() > most {
            return Err(exec_datafusion_err!(
                "the function \"{name}\" does not take {} arguments",
                arguments.len()
            ));
        }
        if arguments.is_empty() && most > 0 {
            let this = Step::new(Axis::This, Test::Any);
            arguments.push(Expr::Path(Start::Context, vec![this]));
        }
        if function.takes_nodes() && !arguments[0].returns_nodes() {
            return Err(exec_datafusion_err!(
                "the function \"{name}\" takes only nodes"
            ));
        }
        Ok(Expr::Call(function, arguments))
    }

    fn location_path(&mut self) -> Result<Expr> {
        let mut steps = vec![];
        self.skip_space();
        if !self.rest().starts_with('/') {
            steps.push(self.step()?);
            self.steps_after(&mut steps)?;
            return Ok(path(Start::Context, steps));
        }
        if !self.rest().starts_with("//") {
            self.take("/");
            if !self.starts_step() {
                return Ok(Expr::Path(Start::Document, steps));
            }
            steps.push(self.step()?);
        }
        self.steps_after(&mut steps)?;
        Ok(path(Start::Document, steps))
    }

    fn starts_step(&mut self) -> bool {
        self.peek_name().is_some() || self.rest().starts_with(['.', '@', '*'])
    }

    /// The steps that follow others, each behind `/` or `//`.
    fn steps_after(&mut self, steps: &mut Vec<Step>) -> Result<()> {
        loop {
            if self.take("//") {
                steps.push(Step::new(Axis::DescendantOrSelf, Test::Any));
                steps.push(self.step()?);
            } else if self.take("/") {
                steps.push(self.step()?);
            } else {
                return Ok(());
            }
        }
    }

    fn step(&mut self) -> Result<Step> {
        self.count_part()?;
        if self.take("..") {
            return Ok(Step::new(Axis::Parent, Test::Any));
        }
        if self.take(".") {
            return Ok(Step::new(Axis::This, Test::Any));
        }
        let axis = self.axis()?;
        let test = self.test()?;
        let predicates = self.predicates()?;
        Ok(Step {
            axis,
            test,
            predicates,
        })
    }

    fn axis(&mut self) -> Result<Axis> {
        if self.take("@") {
            return Ok(Axis::Attribute);
        }
        let Some(name) = self.peek_name() else {
            return Ok(Axis::Child);
        };
        let after = self.rest()[name.len()..].trim_start_matches(is_space);
        if !after.starts_with("::") {
            return Ok(Axis::Child);
        }
        let axis = match name {
            "ancestor" => Axis::Ancestor,
            "ancestor-or-self" => Axis::AncestorOrSelf,
            "attribute" => Axis::Attribute,
            "child" => Axis::Child,
            "descendant" => Axis::Descendant,
            "descendant-or-self" => Axis::DescendantOrSelf,
            "following" => Axis::Following,
            "following-sibling" => Axis::FollowingSibling,
            "parent" => Axis::Parent,
            "preceding" => Axis::Preceding,
            "preceding-sibling" => Axis::PrecedingSibling,
            "self" => Axis::This,
            _ => return Err(exec_datafusion_err!("the axis \"{name}\" is not supported")),
        };
        self.position += name.len();
        self.require("::")?;
        Ok(axis)
    }

    fn test(&mut self) -> Result<Test> {
        if self.take("*") {
            return Ok(Test::AnyName);
        }
        let name = self.peek_name().ok_or_else(|| self.error("a step"))?;
        self.position += name.len();
        if let Some(after) = self.rest().strip_prefix(':')
            && !after.starts_with(':')
        {
            self.position += 1;
            if !self.rest().starts_with('*') {
                let local = self.rest();
                let name = self.peek_name().filter(|_| !local.starts_with(is_space));
                let name = name.ok_or_else(|| self.error("a name"))?;
                self.position += name.len();
            } else {
                self.position += 1;
            }
            return Ok(Test::Nothing);
        }
        if !self.take("(") {
            return Ok(Test::Name(name.to_string()));
        }
        let test = match name {
            "comment" => Test::Comment,
            "node" => Test::Any,
            "processing-instruction" => {
                self.skip_space();
                match self.rest().starts_with(['\'', '"']) {
                    true => match self.primary()? {
                        Some(Expr::Literal(target)) => Test::Instruction(Some(target)),
                        _ => return Err(self.error("a name in quotes")),
                    },
                    false => Test::Instruction(None),
                }
            }
            "text" => Test::Text,
            _ => return Err(exec_datafusion_err!("the test \"{name}()\" is not known")),
        };
        self.require(")")?;
        Ok(test)
    }

    fn predicates(&mut self) -> Result<Vec<Expr>> {
        let mut predicates = vec![];
        while self.take("[") {
            predicates.push(self.expr()?);
            self.require("]")?;
        }
        Ok(predicates)
    }
}

/// A path of `steps`, with the oddities of Java's.
fn path(start: Start, mut steps: Vec<Step>) -> Expr {
    let is_one_walk = is_one_walk(&start, &steps);
    let from_self = matches!(
        steps.first(),
        Some(step) if matches!(step.axis, Axis::This | Axis::DescendantOrSelf)
    );
    if is_one_walk && let Some(last) = steps.last_mut() {
        if from_self && last.axis == Axis::Descendant {
            last.axis = Axis::DescendantOrSelf;
        }
        last.test = match std::mem::replace(&mut last.test, Test::Any) {
            Test::Name(name) => Test::NameWithoutPrefix(name),
            Test::Text => Test::TextNotOnlyCdata,
            test => test,
        };
    }
    // The children of all descendants are the descendants. A predicate may count the children of
    // each node, but counts all nodes of a single walk.
    let mut merged: Vec<Step> = Vec::with_capacity(steps.len());
    for mut step in steps {
        if step.axis == Axis::Child
            && (step.predicates.is_empty() || is_one_walk)
            && merged.pop_if(|last| last.is_all_descendants()).is_some()
        {
            step.axis = Axis::Descendant;
        }
        merged.push(step);
    }
    Expr::Path(start, merged)
}

/// Whether Java finds the nodes of a path in one walk over all descendants, such as those of
/// `//b`, `.//b[c]` and `/descendant::b`. (`isOptimizableForDescendantIterator` in Xalan's
/// `WalkerFactory`.) It then looks for the type of a node: `//b` does not find `<n:b>`, although
/// `/a/b` does, and `//text()` no text of CDATA sections only.
fn is_one_walk(start: &Start, steps: &[Step]) -> bool {
    let from_document = match start {
        Start::Document => 1,
        Start::Context => 0,
        Start::Nodes(..) => return false,
    };
    let Some((last, before)) = steps.split_last() else {
        return false;
    };
    let first = steps[0].axis;
    let is_walk = match (from_document + steps.len(), last.axis) {
        (2 | 3, Axis::Child) => before
            .last()
            .is_some_and(|step| step.axis == Axis::DescendantOrSelf),
        (2, Axis::Descendant | Axis::DescendantOrSelf) => {
            from_document == 1 || matches!(first, Axis::This | Axis::DescendantOrSelf)
        }
        _ => false,
    };
    is_walk
        && before
            .iter()
            .all(|step| matches!(step.test, Test::Any) && step.predicates.is_empty())
        && (before.len() < 2 || first == Axis::This)
        && !last.predicates.iter().any(may_count_in_predicate)
}

/// Whether Java expects that a predicate depends on the position of the node.
/// (`mightBeProximate` in Xalan's `WalkerFactory`.)
fn may_count_in_predicate(predicate: &Expr) -> bool {
    match predicate {
        Expr::Literal(_) | Expr::Number(_) | Expr::Compare(Comparison::NotEqual, ..) => true,
        Expr::Compare(_, left, right) => may_count(left) || may_count(right),
        expr => may_count(expr),
    }
}

/// The same for a part of a predicate.
fn may_count(expr: &Expr) -> bool {
    match expr {
        Expr::Literal(_) | Expr::Number(_) | Expr::Path(..) => false,
        Expr::Call(Function::Last | Function::Position, _) => true,
        Expr::Call(_, arguments) => arguments.iter().any(may_count),
        _ => true,
    }
}

impl Step {
    /// Whether this is `descendant-or-self::node()`, which `//` stands for.
    fn is_all_descendants(&self) -> bool {
        self.axis == Axis::DescendantOrSelf
            && matches!(self.test, Test::Any)
            && self.predicates.is_empty()
    }

    fn new(axis: Axis, test: Test) -> Self {
        Self {
            axis,
            test,
            predicates: vec![],
        }
    }
}
