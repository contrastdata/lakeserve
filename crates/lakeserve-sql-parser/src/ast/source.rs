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

/// An `item` with its text as the user wrote it, which a view or a function keeps.
#[derive(Debug, Clone)]
pub struct Sourced<T> {
    pub item: T,
    pub source: String,
}

pub type SourceQuery = Sourced<Query>;

impl<'a, I, E, P, T> TreeParser<'a, I, E, P> for Sourced<T>
where
    I: Input<'a, Token = Token<'a>> + ValueInput<'a>,
    E: ParserExtra<'a, I> + 'a,
    P: Parser<'a, I, T, E> + Clone + 'a,
    T: 'a,
{
    fn parser(item: P, _options: &'a ParserOptions) -> impl Parser<'a, I, Self, E> + Clone {
        custom(move |input: &mut InputRef<'a, '_, I, E>| {
            skip_whitespace(input);
            let start = input.save();
            let item = input.parse(&item)?;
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
            Ok(Self { item, source })
        })
    }
}

impl<T: TreeSyntax + 'static> TreeSyntax for Sourced<T> {
    fn syntax() -> SyntaxDescriptor {
        SyntaxDescriptor {
            name: format!("Source{}", T::syntax().name),
            node: SyntaxNode::NonTerminal(TypeId::of::<T>()),
            children: vec![(TypeId::of::<T>(), Box::new(T::syntax))],
        }
    }
}

impl<T> TreeText for Sourced<T> {
    fn text(&self) -> String {
        format!("{} ", self.source)
    }
}
