use criterion::{black_box, criterion_group, criterion_main, Criterion};
use riffle_sql::*;
use riffle_storage::*;
use std::sync::Arc;
use tempfile::tempdir;

fn bench_parser(c: &mut Criterion) {
    let parser = SqlParser::new();
    let sql = "SELECT * FROM users WHERE id = 1 AND name = 'test' JOIN orders ON users.id = orders.user_id";
    
    c.bench_function("parse_simple_query", |b| {
        b.iter(|| {
            let _ = parser.parse_query(black_box(sql));
        });
    });
}

fn bench_storage_write(c: &mut Criterion) {
    let dir = tempdir().unwrap();
    let storage = Arc::new(StorageEngine::open(dir.path()).unwrap());
    let catalog = Arc::new(Catalog::new());
    
    let table_id = tokio::runtime::Runtime::new().unwrap().block_on(async {
        storage.create_table("public", "bench", TableSchema::new(vec![
            ColumnDef { name: "id".into(), data_type: DataType::BigInt, nullable: false, default: None, constraints: vec![] },
            ColumnDef { name: "data".into(), data_type: DataType::Text, nullable: true, default: None, constraints: vec![] },
        ])).await.unwrap()
    });
    
    let codec = TupleCodec::new();
    let schema = TableSchema::new(vec![
        ColumnDef { name: "id".into(), data_type: DataType::BigInt, nullable: false, default: None, constraints: vec![] },
        ColumnDef { name: "data".into(), data_type: DataType::Text, nullable: true, default: None, constraints: vec![] },
    ]);
    
    c.bench_function("storage_write", |b| {
        b.iter(|| {
            let mut tuple = Tuple::new();
            tuple.set("id".into(), ScalarValue::Int64(1));
            tuple.set("data".into(), ScalarValue::Utf8("test data".to_string()));
            let _ = codec.encode(&tuple, &schema);
        });
    });
}

fn bench_mvcc(c: &mut Criterion) {
    let dir = tempdir().unwrap();
    let storage = Arc::new(StorageEngine::open(dir.path()).unwrap());
    let catalog = Arc::new(Catalog::new());
    
    let table_id = tokio::runtime::Runtime::new().unwrap().block_on(async {
        storage.create_table("public", "mvcc_bench", TableSchema::new(vec![
            ColumnDef { name: "id".into(), data_type: DataType::BigInt, nullable: false, default: None, constraints: vec![] },
            ColumnDef { name: "value".into(), data_type: DataType::Integer, nullable: true, default: None, constraints: vec![] },
        ])).await.unwrap()
    });
    
    let cf = storage.db.default_column_family();
    
    c.bench_function("mvcc_write_read", |b| {
        b.iter(|| {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let mut txn = storage.begin_transaction().await.unwrap();
                storage.mvcc.put(&mut txn, cf, b"key", Bytes::from("value")).await.unwrap();
                txn.commit().await.unwrap();
                
                let txn2 = storage.begin_transaction().await.unwrap();
                let _ = storage.mvcc.get(&txn2, cf, b"key").await.unwrap();
            });
        });
    });
}

criterion_group!(benches, bench_parser, bench_storage_write, bench_mvcc);
criterion_main!(benches);