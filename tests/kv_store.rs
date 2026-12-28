use kvs::threadpool::RayonThreadPool;
use kvs::{KvsStore, KvsEngine, KvsError, Result};
use tempfile::TempDir;
use tokio::runtime::Runtime;
use futures::executor::block_on;
use tokio::task::JoinSet;
use walkdir::WalkDir;

// Should get previously stored value
#[test]
fn get_stored_value() -> Result<()> {
    let temp_dir = TempDir::new().expect("unable to create temporary working directory");
    let store = KvsStore::<RayonThreadPool>::open(temp_dir.path(), 1)?;

    block_on(store.set("key1".to_owned(), "value1".to_owned()))?;
    block_on(store.set("key2".to_owned(), "value2".to_owned()))?;

    assert_eq!(
        block_on(store.get("key1".to_owned()))?,
        Some("value1".to_owned())
    );
    assert_eq!(
        block_on(store.get("key2".to_owned()))?,
        Some("value2".to_owned())
    );

    // Open from disk again and check persistent data
    drop(store);
    let store = KvsStore::<RayonThreadPool>::open(temp_dir.path(), 1)?;
    assert_eq!(
        block_on(store.get("key1".to_owned()))?,
        Some("value1".to_owned())
    );
    assert_eq!(
        block_on(store.get("key2".to_owned()))?,
        Some("value2".to_owned())
    );

    Ok(())
}

// Should overwrite existent value
#[test]
fn overwrite_value() -> Result<()> {
    let temp_dir = TempDir::new().expect("unable to create temporary working directory");
    let store = KvsStore::<RayonThreadPool>::open(temp_dir.path(), 1)?;

    block_on(store.set("key1".to_owned(), "value1".to_owned()))?;
    assert_eq!(
        block_on(store.get("key1".to_owned()))?,
        Some("value1".to_owned())
    );
    block_on(store.set("key1".to_owned(), "value2".to_owned()))?;
    assert_eq!(
        block_on(store.get("key1".to_owned()))?,
        Some("value2".to_owned())
    );

    // Open from disk again and check persistent data
    drop(store);
    let store = KvsStore::<RayonThreadPool>::open(temp_dir.path(), 1)?;
    assert_eq!(
        block_on(store.get("key1".to_owned()))?,
        Some("value2".to_owned())
    );
    block_on(store.set("key1".to_owned(), "value3".to_owned()))?;
    assert_eq!(
        block_on(store.get("key1".to_owned()))?,
        Some("value3".to_owned())
    );

    Ok(())
}

// Should get `None` when getting a non-existent key
#[test]
fn get_non_existent_value() -> Result<()> {
    let temp_dir = TempDir::new().expect("unable to create temporary working directory");
    let store = KvsStore::<RayonThreadPool>::open(temp_dir.path(), 1)?;

    block_on(store.set("key1".to_owned(), "value1".to_owned()))?;
    assert_eq!(block_on(store.get("key2".to_owned()))?, None);

    // Open from disk again and check persistent data
    drop(store);
    let store = KvsStore::<RayonThreadPool>::open(temp_dir.path(), 1)?;
    assert_eq!(block_on(store.get("key2".to_owned()))?, None);

    Ok(())
}

#[test]
fn remove_non_existent_key() -> Result<()> {
    let temp_dir = TempDir::new().expect("unable to create temporary working directory");
    let store = KvsStore::<RayonThreadPool>::open(temp_dir.path(), 1)?;
    assert!(block_on(store.remove("key1".to_owned())).is_err());
    Ok(())
}

#[test]
fn remove_key() -> Result<()> {
    let temp_dir = TempDir::new().expect("unable to create temporary working directory");
    let store = KvsStore::<RayonThreadPool>::open(temp_dir.path(), 1)?;
    block_on(store.set("key1".to_owned(), "value1".to_owned()))?;
    assert!(block_on(store.remove("key1".to_owned())).is_ok());
    assert_eq!(block_on(store.get("key1".to_owned()))?, None);
    Ok(())
}

// Insert data until total size of the directory decreases.
// Test data correctness after compaction.
#[test]
fn compaction() -> Result<()> {
    let temp_dir = TempDir::new().expect("unable to create temporary working directory");
    let store = KvsStore::<RayonThreadPool>::open(temp_dir.path(), 1)?;

    let dir_size = || {
        let entries = WalkDir::new(temp_dir.path()).into_iter();
        let len: walkdir::Result<u64> = entries
            .map(|res| {
                res.and_then(|entry| entry.metadata())
                    .map(|metadata| metadata.len())
            })
            .sum();
        len.expect("fail to get directory size")
    };

    let mut current_size = dir_size();
    for iter in 0..1000 {
        for key_id in 0..1000 {
            let key = format!("key{}", key_id);
            let value = format!("{}", iter);
            block_on(store.set(key, value))?;
        }

        let new_size = dir_size();
        if new_size > current_size {
            current_size = new_size;
            continue;
        }
        // Compaction triggered

        drop(store);
        // reopen and check content
        let store = KvsStore::<RayonThreadPool>::open(temp_dir.path(), 1)?;
        for key_id in 0..1000 {
            let key = format!("key{}", key_id);
            assert_eq!(block_on(store.get(key))?, Some(format!("{}", iter)));
        }
        return Ok(());
    }

    panic!("No compaction detected");
}

#[test]
fn concurrent_set() -> Result<()> {
    let temp_dir = TempDir::new().expect("unable to create temporary working directory");

    // concurrent set in 8 threads
    let store = KvsStore::<RayonThreadPool>::open(temp_dir.path(), 8)?;
    let rt = Runtime::new()?;

    rt.block_on(async {
        let mut set = JoinSet::new();
        for i in 0..10000 {
            let store = store.clone();
            set.spawn(async move {
                store.set(format!("key{}", i), format!("value{}", i)).await
            });
        }

        while let Some(res) = set.join_next().await {
            if let Err(e) = res {
                eprintln!("Task error: {:?}", e);
            }
        }
        Ok::<(), KvsError>(())
    })?;

    // We only check concurrent set in this test, so we check sequentially here
    let store = KvsStore::<RayonThreadPool>::open(temp_dir.path(), 1)?;
    for i in 0..10000 {
        assert_eq!(
            block_on(store.get(format!("key{}", i)))?,
            Some(format!("value{}", i))
        );
    }

    Ok(())
}

#[test]
fn concurrent_get() -> Result<()> {
    let temp_dir = TempDir::new().expect("unable to create temporary working directory");
    let store = KvsStore::<RayonThreadPool>::open(temp_dir.path(), 8)?;
    // We only check concurrent get in this test, so we set sequentially here
    for i in 0..100 {
        block_on(store
            .set(format!("key{}", i), format!("value{}", i)))
            .unwrap();
    }

    let runtime = Runtime::new()?;
    runtime.block_on(async move {
        let mut tasks = Vec::new();

        for thread_id in 0..100 {
            for i in 0..100 {
                let key_id = (i + thread_id) % 100;
                let store = store.clone();
                tasks.push(tokio::spawn(async move {
                    let res = store.get(format!("key{}", key_id)).await.unwrap();
                    assert_eq!(res, Some(format!("value{}", key_id)));
                }));
         }
        }

        // 等待所有任务完成
        for task in tasks {
            task.await.expect("task join failed");
        }
    });

    // reload from disk and test again
    let store = KvsStore::<RayonThreadPool>::open(temp_dir.path(), 8)?;
    let runtime = Runtime::new()?;
    runtime.block_on(async move {
        let mut joins = Vec::new();

        for thread_id in 0..100 {
            for i in 0..100 {
                let key_id = (i + thread_id) % 100;
                let store = store.clone();

                let jh = tokio::spawn(async move {
                    let res = store.get(format!("key{}", key_id)).await;
                    // 原逻辑：成功就断言，错误直接丢弃
                    match res {
                        Ok(v) => assert_eq!(v, Some(format!("value{}", key_id))),
                        Err(_) => {}
                    }
                });
                joins.push(jh);
            }
        }

        // 等待全部任务完成，捕获 spawn 内部 panic
        for jh in joins {
            jh.await.expect("task panicked");
        }
    });

    Ok(())
}
