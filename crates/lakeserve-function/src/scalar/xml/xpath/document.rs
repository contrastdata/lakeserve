//! The XML documents that XPath expressions read, as Spark's parser builds them: it does not know
//! of namespaces, so that prefixes are parts of names and `xmlns` attributes declare nothing.

use std::borrow::Cow;

use datafusion_common::{DataFusionError, Result, exec_datafusion_err};
use xmlparser::{ElementEnd, EntityDefinition, StrSpan, Token, Tokenizer};

/// How many references to entities a document may have, those in entities included, and how much
/// text they may stand for in all. A few entities that refer to each other, or one long entity
/// with many references, could otherwise make texts of any length of a short document.
const MAX_ENTITY_REFERENCES: usize = 64_000;
const MAX_ENTITY_DEPTH: usize = 32;
const MAX_ENTITY_TEXT: usize = 10_000_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NodeKind {
    Document,
    Element,
    Attribute,
    Text,
    Comment,
    Instruction,
}

#[derive(Debug)]
struct Node<'a> {
    kind: NodeKind,
    /// The name of an element or attribute with its prefix, or the target of an instruction.
    name: &'a str,
    /// The text of any node but an element or the document.
    text: Cow<'a, str>,
    /// The length of the text up to the first border of a CDATA section.
    first_section: usize,
    /// Whether the text is made of CDATA sections only.
    is_only_cdata: bool,
    parent: usize,
    /// The number of the first node after this one and all that are in it.
    end: usize,
}

/// The nodes of a document, numbered in document order from the document itself, which is 0.
/// The attributes of an element follow it by name and come before its children.
#[derive(Debug)]
pub(crate) struct Document<'a> {
    nodes: Vec<Node<'a>>,
}

fn invalid(reason: impl std::fmt::Display) -> DataFusionError {
    exec_datafusion_err!("Invalid XML document: {reason}")
}

impl<'a> Document<'a> {
    pub(crate) const ROOT: usize = 0;

    pub(crate) fn parse(xml: &'a str) -> Result<Self> {
        let mut document = Self {
            nodes: Vec::with_capacity(xml.len() / 24 + 4),
        };
        document.push(NodeKind::Document, "", Cow::Borrowed(""), 0);
        let mut entities = Entities::default();
        let mut current = Self::ROOT;
        for token in Tokenizer::from(xml) {
            match token.map_err(invalid)? {
                Token::ElementStart { span, .. } => {
                    if current == Self::ROOT && document.elements_of_root() > 0 {
                        return Err(invalid("a second root element"));
                    }
                    let name = span.as_str().trim_start_matches('<');
                    current = document.push(NodeKind::Element, name, Cow::Borrowed(""), current);
                }
                Token::Attribute {
                    prefix,
                    local,
                    value,
                    ..
                } => {
                    let name = match prefix.is_empty() {
                        true => local.as_str(),
                        false => &xml[prefix.start()..local.end()],
                    };
                    let value = entities.expand(value.as_str(), true)?;
                    document.push(NodeKind::Attribute, name, value, current);
                }
                Token::ElementEnd { end, .. } => {
                    match end {
                        ElementEnd::Open => {
                            document.finish_attributes(current)?;
                            continue;
                        }
                        ElementEnd::Empty => document.finish_attributes(current)?,
                        ElementEnd::Close(prefix, local) => {
                            let (prefix, local) = (prefix.as_str(), local.as_str());
                            let name = document.nodes[current].name;
                            if split_name(name) != (prefix, local) || current == Self::ROOT {
                                return Err(invalid(format!(
                                    "the element \"{name}\" ends with \"{local}\""
                                )));
                            }
                        }
                    }
                    document.nodes[current].end = document.nodes.len();
                    current = document.nodes[current].parent;
                }
                Token::Text { text } if current == Self::ROOT => {
                    if !text.as_str().trim_matches(is_space).is_empty() {
                        return Err(invalid("text outside of the root element"));
                    }
                }
                Token::Text { text } => {
                    let text = entities.expand(text.as_str(), false)?;
                    document.push_text(text, false, current);
                }
                Token::Cdata { text, .. } => {
                    document.push_text(normalize_newlines(text.as_str()), true, current);
                }
                Token::Comment { text, .. } => {
                    let text = normalize_newlines(text.as_str());
                    document.push(NodeKind::Comment, "", text, current);
                }
                Token::ProcessingInstruction {
                    target, content, ..
                } => {
                    let content = content.map_or("", |content| content.as_str());
                    let content = normalize_newlines(content);
                    document.push(NodeKind::Instruction, target.as_str(), content, current);
                }
                Token::EntityDeclaration {
                    name, definition, ..
                } => entities.declare(name, definition),
                Token::Declaration { .. }
                | Token::DtdStart { .. }
                | Token::EmptyDtd { .. }
                | Token::DtdEnd { .. } => {}
            }
        }
        if current != Self::ROOT {
            let name = document.nodes[current].name;
            return Err(invalid(format!("the element \"{name}\" does not end")));
        }
        if document.elements_of_root() == 0 {
            return Err(invalid("it has no root element"));
        }
        document.nodes[Self::ROOT].end = document.nodes.len();
        Ok(document)
    }

    fn push(&mut self, kind: NodeKind, name: &'a str, text: Cow<'a, str>, parent: usize) -> usize {
        let number = self.nodes.len();
        self.nodes.push(Node {
            kind,
            name,
            first_section: text.len(),
            text,
            is_only_cdata: false,
            parent,
            end: number + 1,
        });
        number
    }

    /// Adds a text to the element `parent`. Texts and CDATA sections next to each other are one
    /// node for XPath.
    fn push_text(&mut self, text: Cow<'a, str>, is_cdata: bool, parent: usize) {
        match self.nodes.last_mut() {
            Some(last) if last.kind == NodeKind::Text && last.parent == parent => {
                last.text.to_mut().push_str(&text);
                last.is_only_cdata &= is_cdata;
            }
            _ => {
                let number = self.push(NodeKind::Text, "", text, parent);
                self.nodes[number].is_only_cdata = is_cdata;
            }
        }
    }

    /// Puts the attributes of `element`, the last nodes, in the order of their names, without the
    /// declarations of namespaces.
    fn finish_attributes(&mut self, element: usize) -> Result<()> {
        let start = element + 1;
        if start == self.nodes.len() {
            return Ok(());
        }
        let attributes = &mut self.nodes[start..];
        attributes.sort_by_key(|attribute| attribute.name);
        if let Some(pair) = attributes.windows(2).find(|x| x[0].name == x[1].name) {
            return Err(invalid(format!("two attributes \"{}\"", pair[0].name)));
        }
        let is_declaration = |name: &str| name == "xmlns" || name.starts_with("xmlns:");
        if attributes.iter().any(|x| is_declaration(x.name)) {
            let mut attributes = self.nodes.split_off(start);
            attributes.retain(|x| !is_declaration(x.name));
            self.nodes.append(&mut attributes);
        }
        for (number, attribute) in self.nodes.iter_mut().enumerate().skip(start) {
            attribute.end = number + 1;
        }
        Ok(())
    }

    fn elements_of_root(&self) -> usize {
        self.children(Self::ROOT)
            .filter(|node| self.kind(*node) == NodeKind::Element)
            .count()
    }

    pub(crate) fn len(&self) -> usize {
        self.nodes.len()
    }

    pub(crate) fn kind(&self, node: usize) -> NodeKind {
        self.nodes[node].kind
    }

    /// The name of an element or attribute with its prefix, or the target of an instruction.
    pub(crate) fn name(&self, node: usize) -> &'a str {
        self.nodes[node].name
    }

    /// Whether `node` is a text made of CDATA sections only.
    pub(crate) fn is_only_cdata(&self, node: usize) -> bool {
        self.nodes[node].is_only_cdata
    }

    pub(crate) fn local_name(&self, node: usize) -> &'a str {
        split_name(self.name(node)).1
    }

    pub(crate) fn parent(&self, node: usize) -> Option<usize> {
        (node != Self::ROOT).then(|| self.nodes[node].parent)
    }

    /// The number of the first node after `node` and all that are in it.
    pub(crate) fn end(&self, node: usize) -> usize {
        match node {
            Self::ROOT => self.nodes.len(),
            _ => self.nodes[node].end,
        }
    }

    pub(crate) fn attributes(&self, node: usize) -> impl Iterator<Item = usize> + '_ {
        (node + 1..self.end(node)).take_while(|x| self.kind(*x) == NodeKind::Attribute)
    }

    pub(crate) fn children(&self, node: usize) -> impl Iterator<Item = usize> + '_ {
        let first = node + 1 + self.attributes(node).count();
        self.siblings(first, self.end(node))
    }

    pub(crate) fn following_siblings(&self, node: usize) -> impl Iterator<Item = usize> + '_ {
        match self.parent(node) {
            Some(parent) if self.kind(node) != NodeKind::Attribute => {
                self.siblings(self.end(node), self.end(parent))
            }
            _ => self.siblings(0, 0),
        }
    }

    /// The node `first` and its following siblings, up to the node `end`.
    fn siblings(&self, first: usize, end: usize) -> impl Iterator<Item = usize> + '_ {
        let mut next = first;
        std::iter::from_fn(move || {
            let node = (next < end).then_some(next)?;
            next = self.end(node);
            Some(node)
        })
    }

    /// The string value of XPath: the text of a node, or all texts in an element.
    pub(crate) fn string_value(&self, node: usize) -> Cow<'_, str> {
        if !matches!(self.kind(node), NodeKind::Element | NodeKind::Document) {
            return Cow::Borrowed(&self.nodes[node].text);
        }
        let mut texts = self.nodes[node..self.end(node)]
            .iter()
            .filter(|node| node.kind == NodeKind::Text)
            .map(|node| node.text.as_ref());
        let first = texts.next().unwrap_or_default();
        match texts.next() {
            None => Cow::Borrowed(first),
            Some(second) => {
                let mut value = [first, second].concat();
                value.extend(texts);
                Cow::Owned(value)
            }
        }
    }

    /// Java's `Node.getNodeValue`, NULL for an element or the document. Of a text with CDATA
    /// sections, it is what comes before the first border of one.
    pub(crate) fn node_value(&self, node: usize) -> Option<&str> {
        let node = &self.nodes[node];
        match node.kind {
            NodeKind::Element | NodeKind::Document => None,
            _ => Some(&node.text[..node.first_section]),
        }
    }
}

/// The prefix of a name, empty for none, and the rest of the name.
fn split_name(name: &str) -> (&str, &str) {
    name.split_once(':').unwrap_or(("", name))
}

/// Whether a character is white space in XML.
pub(crate) fn is_space(c: char) -> bool {
    matches!(c, ' ' | '\t' | '\n' | '\r')
}

fn normalize_newlines(text: &str) -> Cow<'_, str> {
    match text.contains('\r') {
        true => Cow::Owned(text.replace("\r\n", "\n").replace('\r', "\n")),
        false => Cow::Borrowed(text),
    }
}

/// The entities that the document type declares.
#[derive(Default)]
struct Entities<'a> {
    /// The name and the text of each.
    declared: Vec<(&'a str, &'a str)>,
    references: usize,
    /// The bytes of the declared entities that were put in texts.
    expanded: usize,
}

impl<'a> Entities<'a> {
    fn declare(&mut self, name: StrSpan<'a>, definition: EntityDefinition<'a>) {
        // An external entity stays unknown: a query reads no files or addresses in a document.
        if let EntityDefinition::EntityValue(value) = definition {
            self.declared.push((name.as_str(), value.as_str()));
        }
    }

    /// The text or the value of an attribute that `raw` stands for.
    fn expand<'t>(&mut self, raw: &'t str, is_attribute: bool) -> Result<Cow<'t, str>> {
        let is_special = |byte: &u8| match byte {
            b'&' | b'\r' => true,
            b'\n' | b'\t' => is_attribute,
            _ => false,
        };
        if !raw.as_bytes().iter().any(is_special) {
            return Ok(Cow::Borrowed(raw));
        }
        let mut text = String::with_capacity(raw.len());
        self.expand_into(raw, is_attribute, 0, &mut text)?;
        Ok(Cow::Owned(text))
    }

    fn expand_into(
        &mut self,
        raw: &str,
        is_attribute: bool,
        depth: usize,
        text: &mut String,
    ) -> Result<()> {
        let mut rest = raw;
        while let Some(at) = rest.find(['&', '\r', '\n', '\t']) {
            text.push_str(&rest[..at]);
            let special = &rest[at..];
            if let Some(reference) = special.strip_prefix('&') {
                let (reference, after) = reference
                    .split_once(';')
                    .ok_or_else(|| invalid("a reference without its end"))?;
                self.expand_reference(reference, is_attribute, depth, text)?;
                rest = after;
                continue;
            }
            let newline = special
                .strip_prefix("\r\n")
                .or_else(|| special.strip_prefix(['\r', '\n']));
            text.push(match newline {
                _ if is_attribute => ' ',
                Some(_) => '\n',
                None => '\t',
            });
            rest = newline.unwrap_or(&special[1..]);
        }
        text.push_str(rest);
        Ok(())
    }

    fn expand_reference(
        &mut self,
        name: &str,
        is_attribute: bool,
        depth: usize,
        text: &mut String,
    ) -> Result<()> {
        let unknown = || invalid(format!("the reference \"&{name};\" is not known"));
        if let Some(number) = name.strip_prefix('#') {
            let (digits, radix) = match number.strip_prefix('x') {
                Some(digits) => (digits, 16),
                None => (number, 10),
            };
            let is_number = digits.chars().all(|c| c.is_digit(radix));
            let c = u32::from_str_radix(digits, radix)
                .ok()
                .and_then(char::from_u32)
                .filter(|c| is_number && (*c >= ' ' || is_space(*c)))
                .filter(|c| !matches!(c, '\u{fffe}' | '\u{ffff}'))
                .ok_or_else(unknown)?;
            text.push(c);
            return Ok(());
        }
        let predefined = match name {
            "lt" => Some('<'),
            "gt" => Some('>'),
            "amp" => Some('&'),
            "quot" => Some('"'),
            "apos" => Some('\''),
            _ => None,
        };
        if let Some(c) = predefined {
            text.push(c);
            return Ok(());
        }
        let declared = self.declared.iter().find(|(declared, _)| *declared == name);
        let value = declared.ok_or_else(unknown)?.1;
        if value.contains('<') {
            return Err(invalid(format!("the entity \"{name}\" has markup")));
        }
        self.references += 1;
        self.expanded += value.len();
        if self.references > MAX_ENTITY_REFERENCES
            || depth == MAX_ENTITY_DEPTH
            || self.expanded > MAX_ENTITY_TEXT
        {
            return Err(invalid("its entities refer to too many others"));
        }
        self.expand_into(value, is_attribute, depth + 1, text)
    }
}
