use std::collections::BTreeMap;

use fluent_bundle::{FluentArgs, FluentValue};
use fluent_syntax::ast::{Expression, InlineExpression, Pattern, PatternElement};

use super::shape::Shape;
use crate::bundle::Bundle;

#[derive(Clone)]
enum Sample {
    Text(String),
    Number(f64),
}

pub(super) fn check(bundle: &Bundle, pattern: &Pattern<&str>, shape: &Shape) -> Result<(), String> {
    let mut patterns = Vec::new();
    collect_patterns(pattern, &mut patterns);
    let mut base: BTreeMap<_, _> = shape
        .variables
        .iter()
        .map(|name| (name.clone(), Sample::Text("sample".into())))
        .collect();
    let mut choices = Vec::new();
    for (name, selection) in &shape.selectors {
        let Some(variable) = name.strip_prefix('$') else {
            continue;
        };
        let mut values = Vec::new();
        if selection.plural {
            values.extend([0.0, 1.0, 2.0, 3.0, 5.0, 11.0, 21.0, 101.0, 1.5].map(Sample::Number));
        }
        for key in &selection.keys {
            let sample = match key.strip_prefix('=') {
                Some(number) => number.parse::<f64>().ok().map(Sample::Number),
                None if !selection.plural => Some(Sample::Text(key.clone())),
                None => None,
            };
            if let Some(sample) = sample {
                values.push(sample);
            }
        }
        if let Some(first) = values.first() {
            base.insert(variable.into(), first.clone());
        }
        choices.push((variable, values));
    }
    render_patterns(bundle, &patterns, &base)?;
    // Inspect each branch independently as well, avoiding exponential combinations of selectors.
    for (name, values) in choices {
        for value in values {
            let mut sample = base.clone();
            sample.insert(name.into(), value);
            render_patterns(bundle, &patterns, &sample)?;
        }
    }
    Ok(())
}

fn render_patterns(
    bundle: &Bundle,
    patterns: &[&Pattern<&str>],
    values: &BTreeMap<String, Sample>,
) -> Result<(), String> {
    let mut args = FluentArgs::new();
    for (name, sample) in values {
        let value = match sample {
            Sample::Text(text) => FluentValue::from(text.as_str()),
            Sample::Number(number) => FluentValue::from(*number),
        };
        args.set(name.as_str(), value);
    }
    for pattern in patterns {
        let mut errors = Vec::new();
        let text = bundle.format_pattern(pattern, Some(&args), &mut errors);
        if !errors.is_empty() {
            return Err(format!("Formatting errors: {errors:?}"));
        }
        if text.trim().is_empty() {
            return Err("Empty formatted translation".into());
        }
    }
    Ok(())
}

fn collect_patterns<'a>(pattern: &'a Pattern<&'a str>, patterns: &mut Vec<&'a Pattern<&'a str>>) {
    patterns.push(pattern);
    for element in &pattern.elements {
        if let PatternElement::Placeable { expression } = element {
            collect_expression(expression, patterns);
        }
    }
}

fn collect_expression<'a>(
    expression: &'a Expression<&'a str>,
    patterns: &mut Vec<&'a Pattern<&'a str>>,
) {
    match expression {
        Expression::Select { variants, .. } => {
            for variant in variants {
                collect_patterns(&variant.value, patterns);
            }
        }
        Expression::Inline(InlineExpression::Placeable { expression }) => {
            collect_expression(expression, patterns)
        }
        Expression::Inline(_) => {}
    }
}
