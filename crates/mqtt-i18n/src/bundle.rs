use fluent_bundle::{FluentArgs, FluentResource, concurrent::FluentBundle};

use crate::{CatalogResource, Language};

pub(crate) type Bundle = FluentBundle<FluentResource>;

pub(crate) fn build(
    language: Language,
    resources: &[CatalogResource<'_>],
) -> Result<Bundle, String> {
    let locale = language
        .tag()
        .parse()
        .map_err(|error| format!("Invalid locale: {error}"))?;
    let mut bundle = Bundle::new_concurrent(vec![locale]);
    // Both supported languages are left-to-right; keep terminal output free of isolation controls.
    bundle.set_use_isolating(false);
    for resource in resources {
        let parsed = FluentResource::try_new(resource.source.to_owned())
            .map_err(|(_, errors)| format!("{}: syntax errors: {errors:?}", resource.name))?;
        bundle
            .add_resource(parsed)
            .map_err(|errors| format!("{}: duplicate identifiers: {errors:?}", resource.name))?;
    }
    Ok(bundle)
}

pub(crate) fn render(bundle: &Bundle, id: &str, args: &FluentArgs<'_>) -> Option<String> {
    let (message, attribute) = match id.split_once('.') {
        Some((message, attribute)) => (message, Some(attribute)),
        None => (id, None),
    };
    let message = bundle.get_message(message)?;
    let pattern = match attribute {
        Some(attribute) => message.get_attribute(attribute)?.value(),
        None => message.value()?,
    };
    let mut errors = Vec::new();
    let value = bundle.format_pattern(pattern, Some(args), &mut errors);
    if errors.is_empty() && !value.trim().is_empty() {
        Some(value.into_owned())
    } else {
        None
    }
}
