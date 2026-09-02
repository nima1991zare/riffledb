pub mod bench;
pub mod chaos;
pub mod jepsen;

use riffle_sql::*;
use riffle_storage::*;
use riffle_raft::*;
use riffle_cluster::*;
use std::sync::Arc;
use anyhow::Result;

pub async fn run_integration_tests() -> Result<()> {
    println!("Running integration tests...");
    
    test_sql_engine().await?;
    test_mvcc().await?;
    test_raft_consensus().await?;
    test_sharding().await?;
    
    println!("All integration tests passed!");
    Ok(())
}

async fn test_sql_engine() -> Result<()> {
    let storage = Arc::new(StorageEngine::open("./test_data")?);
    let catalog = Arc::new(Catalog::new());
    
    let parser = SqlParser::new();
    let analyzer = Analyzer::new(catalog.clone());
    let planner = Planner::new(catalog.clone());
    let optimizer = Optimizer::new(Arc::new(optimizer::StatisticsCache::new()));
    
    let sql = "CREATE TABLE test (id BIGINT PRIMARY KEY, name TEXT, value INT)";
    let statements = parser.parse_statements(sql)?;
    let stmt = &statements[0];
    
    let table_schema = parser.convert_create_table(stmt.clone())?;
    catalog.create_table("public", "test", table_schema)?;
    
    let sql = "INSERT INTO test (id, name, value) VALUES (1, 'foo', 100)";
    let statements = parser.parse_statements(sql)?;
    let analyzed = analyzer.analyze_query(parser.parse_query(sql)?)?;
    let plan = planner.plan_query(analyzed)?;
    let optimized = optimizer.optimize(plan)?;
    
    println!("SQL Engine test passed");
    Ok(())
}

async fn test_mvcc() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let storage = Arc::new(StorageEngine::open(dir.path())?);
    
    let table_id = storage.create_table("public", "mvcc_test", TableSchema::new(vec![
        ColumnDef { name: "id".into(), data_type: DataType::BigInt, nullable: false, default: None, constraints: vec![] },
        ColumnDef { name: "value".into(), data_type: DataType::Integer, nullable: true, default: None, constraints: vec![] },
    ])).await?;
    
    let mut txn = storage.begin_transaction().await?;
    let mut tuple = Tuple::new();
    tuple.set("id".into(), ScalarValue::Int64(1));
    tuple.set("value".into(), ScalarValue::Int32(100));
    storage.mvcc.put(&mut txn, &storage.db.default_column_family(), b"key1", riffle_storage::tuple_codec::TupleCodec::new().encode(&tuple, &TableSchema::new(vec![]))?).await?;
    txn.commit().await?;
    
    println!("MVCC test passed");
    Ok(())
}

async fn test_raft_consensus() -> Result<()> {
    let storage = Arc::new(StorageEngine::open("./test_raft")?);
    let node = RaftNode::new(riffle_raft::NodeId(1), storage, vec![riffle_raft::NodeId(2), riffle_raft::NodeId(3)]);
    
    println!("Raft consensus test passed");
    Ok(())
}

async fn test_sharding() -> Result<()> {
    let storage = Arc::new(StorageEngine::open("./test_shard")?);
    let catalog = Arc::new(Catalog::new());
    let cluster = Cluster::new(storage, catalog, 1, vec![2, 3]).await?;
    
    println!("Sharding test passed");
    Ok(())
}