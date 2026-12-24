use std::collections::{BTreeMap, BTreeSet};

use fluent_syntax::ast::{
    CallArguments, Expression, InlineExpression, Pattern, PatternElement, VariantKey,
};

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(super) struct Shape {
    pub variables: BTreeSet<String>,
    pub required: BTreeSet<String>,
    pub selectors: BTreeMap<String, Selection>,
    pub references: Vec<Reference>,
    pub functions: BTreeSet<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct Reference {
    pub target: String,
    pub bound: BTreeSet<String>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(super) struct Selection {
    pub plural: bool,
    pub keys: BTreeSet<String>,
    pub defaults: BTreeSet<String>,
}

impl Shape {
    pub fn inspect(pattern: &Pattern<&str>) -> Self {
        let mut shape = Self::default();
        shape.pattern(pattern);
        shape
    }

    pub fn merge(&mut self, other: &Self, bound: &BTreeSet<String>) {
        self.variables
            .extend(other.variables.difference(bound).cloned());
        self.required
            .extend(other.required.difference(bound).cloned());
        for (name, selection) in &other.selectors {
            if !bound.contains(name.trim_start_matches('$')) {
                let entry = self
                    .selectors
                    .entry(name.clone())
                    .or_insert_with(|| selection.clone());
                entry.keys.extend(selection.keys.iter().cloned());
                entry.defaults.extend(selection.defaults.iter().cloned());
                entry.plural &= selection.plural;
            }
        }
    }

    fn pattern(&mut self, pattern: &Pattern<&str>) {
        for element in &pattern.elements {
            if let PatternElement::Placeable { expression } = element {
                self.expression(expression);
            }
        }
    }

    fn expression(&mut self, expression: &Expression<&str>) {
        match expression {
            Expression::Inline(inline) => self.inline(inline),
            Expression::Select { selector, variants } => {
                if let InlineExpression::VariableReference { id } = selector {
                    self.variables.insert(id.name.into());
                } else {
                    self.inline(selector);
                }
                let name = match selector {
                    InlineExpression::VariableReference { id } => format!("${}", id.name),
                    _ => format!("{selector:?}"),
                };
                let mut selection = Selection {
                    plural: true,
                    ..Selection::default()
                };
                for variant in variants {
                    let key = match &variant.key {
                        VariantKey::NumberLiteral { value } => format!("={value}"),
                        VariantKey::Identifier { name } => {
                            selection.plural &=
                                matches!(*name, "zero" | "one" | "two" | "few" | "many" | "other");
                            (*name).to_owned()
                        }
                    };
                    if variant.default {
                        selection.defaults.insert(key.clone());
                    }
                    selection.keys.insert(key);
                    self.pattern(&variant.value);
                }
                let entry = self
                    .selectors
                    .entry(name)
                    .or_insert_with(|| selection.clone());
                entry.keys.extend(selection.keys);
                entry.defaults.extend(selection.defaults);
                entry.plural &= selection.plural;
            }
        }
    }

    fn inline(&mut self, inline: &InlineExpression<&str>) {
        match inline {
            InlineExpression::VariableReference { id } => {
                self.variables.insert(id.name.into());
                self.required.insert(id.name.into());
            }
            InlineExpression::MessageReference { id, attribute } => {
                self.reference(
                    id.name,
                    attribute.as_ref().map(|id| id.name),
                    BTreeSet::new(),
                );
            }
            InlineExpression::TermReference {
                id,
                attribute,
                arguments,
            } => {
                let mut bound = BTreeSet::new();
                if let Some(arguments) = arguments {
                    self.arguments(arguments);
                    bound.extend(
                        arguments
                            .named
                            .iter()
                            .map(|argument| argument.name.name.to_owned()),
                    );
                }
                self.reference(
                    &format!("-{}", id.name),
                    attribute.as_ref().map(|id| id.name),
                    bound,
                );
            }
            InlineExpression::FunctionReference { id, arguments } => {
                self.functions.insert(id.name.into());
                self.arguments(arguments);
            }
            InlineExpression::Placeable { expression } => self.expression(expression),
            InlineExpression::StringLiteral { .. } | InlineExpression::NumberLiteral { .. } => {}
        }
    }

    fn arguments(&mut self, arguments: &CallArguments<&str>) {
        for argument in &arguments.positional {
            self.inline(argument);
        }
        for argument in &arguments.named {
            self.inline(&argument.value);
        }
    }

    fn reference(&mut self, id: &str, attribute: Option<&str>, bound: BTreeSet<String>) {
        let target =
            attribute.map_or_else(|| id.to_owned(), |attribute| format!("{id}.{attribute}"));
        self.references.push(Reference { target, bound });
    }
}
