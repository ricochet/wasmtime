#![cfg(all(
    feature = "component-model-async",
    feature = "cranelift",
    feature = "wat"
))]

use wasmtime::component::{Component, Linker, Val};
use wasmtime::{Config, Engine, Result, Store};

#[tokio::test]
async fn error_context_host_values_own_their_message() -> Result<()> {
    use wasmtime::component::ErrorContext;
    use wasmtime_component_util::REALLOC_AND_FREE;
    let mut config = Config::new();
    config
        .wasm_component_model_async(true)
        .wasm_component_model_error_context(true);
    let engine = Engine::new(&config)?;
    let component = Component::new(
        &engine,
        format!(
            r#"
        (component
          (core module $libc (memory (export "memory") 1) {REALLOC_AND_FREE})
          (core instance $libc (instantiate $libc))
          (core func $new (canon error-context.new (memory (core memory $libc "memory"))))
          (core func $message (canon error-context.debug-message
            (memory (core memory $libc "memory")) (realloc (core func $libc "realloc"))))
          (core func $drop (canon error-context.drop))
          (core module $m
            (import "" "new" (func $new (param i32 i32) (result i32)))
            (import "" "message" (func $message (param i32 i32)))
            (import "" "drop" (func $drop (param i32)))
            (global $last (mut i32) (i32.const 0))
            (func (export "new") (param i32 i32) (result i32)
              local.get 0 local.get 1 call $new global.set $last global.get $last)
            (func (export "release") global.get $last call $drop)
            (func (export "message") (param i32) (result i32)
              local.get 0 i32.const 0 call $message
              local.get 0 call $drop i32.const 0))
          (core instance $m (instantiate $m (with "" (instance
            (export "new" (func $new)) (export "message" (func $message))
            (export "drop" (func $drop))))))
          (func (export "new") (param "message" string) (result error-context)
            (canon lift (core func $m "new") (memory (core memory $libc "memory"))
              (realloc (core func $libc "realloc"))))
          (func (export "release") (canon lift (core func $m "release")))
          (func (export "message") (param "context" error-context) (result string)
            (canon lift (core func $m "message") (memory (core memory $libc "memory")))))
    "#
        ),
    )?;
    for message in ["", "Unicode 🦀", &"x".repeat(100_000)] {
        let mut source = Store::new(&engine, ());
        let instance = Linker::new(&engine)
            .instantiate_async(&mut source, &component)
            .await?;
        let new = instance.get_typed_func::<(String,), (ErrorContext,)>(&mut source, "new")?;
        let (context,) = source
            .run_concurrent(async |accessor| {
                new.call_concurrent(accessor, (message.to_string(),)).await
            })
            .await??;
        let release = instance.get_typed_func::<(), ()>(&mut source, "release")?;
        source
            .run_concurrent(async |accessor| release.call_concurrent(accessor, ()).await)
            .await??;
        assert_eq!(context.debug_message(), message);
        // The guest has dropped its handle; the host value survives it
        // and the destruction of its source store.
        source.assert_concurrent_state_empty();
        drop(source);
        for _ in 0..2 {
            let mut destination = Store::new(&engine, ());
            destination.set_max_component_handles(4);
            let instance = Linker::new(&engine)
                .instantiate_async(&mut destination, &component)
                .await?;
            let get = instance
                .get_typed_func::<(ErrorContext,), (String,)>(&mut destination, "message")?;
            let dynamic = instance.get_func(&mut destination, "message").unwrap();
            destination
                .run_concurrent(async |accessor| {
                    for _ in 0..3 {
                        let (actual,) = get.call_concurrent(accessor, (context.clone(),)).await?;
                        assert_eq!(actual, message);
                        let mut results = [Val::Bool(false)];
                        dynamic
                            .call_concurrent(accessor, &[context.clone().into_val()], &mut results)
                            .await?;
                        assert_eq!(results, [Val::String(message.to_string())]);
                    }
                    Ok::<_, wasmtime::Error>(())
                })
                .await??;
            destination.assert_concurrent_state_empty();
        }
    }
    Ok(())
}
