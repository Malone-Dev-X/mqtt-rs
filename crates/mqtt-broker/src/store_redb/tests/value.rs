use super::*;

#[test]
fn slice_value_preserves_legacy_vec_u8_encoding() -> TestResult {
    let db = Arc::new(
        redb::Database::builder().create_with_backend(redb::backends::InMemoryBackend::new())?,
    );
    let legacy: redb::TableDefinition<'static, String, Vec<u8>> =
        redb::TableDefinition::new("compat");
    let values = [
        Vec::new(),
        vec![1],
        vec![7; 253],
        vec![8; 254],
        vec![9; 65_535],
        vec![10; 65_536],
    ];
    let transaction = db.begin_write()?;
    {
        let mut table = transaction.open_table(legacy)?;
        for (index, value) in values.iter().enumerate() {
            table.insert(format!("legacy/{index}"), value.clone())?;
        }
    }
    transaction.commit()?;

    let compat: TableDef = redb::TableDefinition::new("compat");
    let store = RedbStore::from_db(db.clone());
    for (index, expected) in values.iter().enumerate() {
        assert_eq!(
            store.read(compat, format!("legacy/{index}"))?.as_ref(),
            Some(expected)
        );
    }
    let written = vec![11; 70_000];
    store.write(compat, "written".into(), Some(written.clone()))?;

    let read = db.begin_read()?;
    let table = read.open_table(legacy)?;
    let value = table.get("written".to_owned())?.ok_or("missing value")?;
    assert_eq!(value.value(), written);
    let empty = table.get("legacy/0".to_owned())?.ok_or("missing empty")?;
    assert!(empty.value().is_empty());
    Ok(())
}
