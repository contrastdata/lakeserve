use std::any::TypeId;

use chumsky::Parser;
use chumsky::extra::ParserExtra;
use chumsky::input::{Input, InputRef, ValueInput};
use chumsky::prelude::custom;

use crate::ast::query::Query;
use crate::options::ParserOptions;
use crate::token::Token;
use crate::tree::{SyntaxDescriptor, SyntaxNode, TreeParser, TreeSyntax, TreeText};
use crate::utils::skip_whitespace;

/// A query with its text as the user wrote it, which a view keeps.
#[derive(Debug, Clone)]
pub struct SourceQuery {
    pub query: Query,
    pub source: String,
}

impl<'a, I, E, P> TreeParser<'a, I, E, P> for SourceQuery
where
    I: Input<'a, Token = Token<'a>> + ValueInput<'a>,
    E: ParserExtra<'a, I> + 'a,
    P: Parser<'a, I, Query, E> + Clone + 'a,
{
    fn parser(query: P, _options: &'a ParserOptions) -> impl Parser<'a, I, Self, E> + Clone {
        custom(move |input: &mut InputRef<'a, '_, I, E>| {
            skip_whitespace(input);
            let start = input.save();
            let query = input.parse(&query)?;
            let end = input.save();
            input.rewind(start);
            let mut source = String::new();
            let mut length = 0;
            while input.cursor() < *end.cursor()
                && let Some(token) = input.next()
            {
                token.push_source(&mut source);
                if !token.is_whitespace() {
                    length = source.len();
                }
            }
            source.truncate(length);
            input.rewind(end);
            Ok(Self { query, source })
        })
    }
}

impl TreeSyntax for SourceQuery {
    fn syntax() -> SyntaxDescriptor {
        SyntaxDescriptor {
            name: "SourceQuery".to_string(),
            node: SyntaxNode::NonTerminal(TypeId::of::<Query>()),
            children: vec![(TypeId::of::<Query>(), Box::new(Query::syntax))],
        }
    }
}

impl TreeText for SourceQuery {
    fn text(&self) -> String {
        format!("{} ", self.source)
    }
}
