///|
#cfg(any(target="native", target="wasm"))
priv struct CloseBackend {
  tasks : Array[@coroutine.Coroutine]
  closes : Ref[Int]
}

///|
#cfg(any(target="native", target="wasm"))
impl WatcherBackend for CloseBackend with fn retirement_tasks(self) {
  self.tasks
}

///|
#cfg(any(target="native", target="wasm"))
impl WatcherBackend for CloseBackend with fn close(self) {
  self.closes.val += 1
  for task in self.tasks {
    task.cancel()
  }
}

///|
#cfg(any(target="native", target="wasm"))
impl WatcherBackend for CloseBackend with fn wait(_self) {
  abort("unexpected public wait")
}

///|
#cfg(any(target="native", target="wasm"))
impl WatcherBackend for CloseBackend with fn add_file(
  _self,
  _path,
  is_dir~,
  identity~,
  context~,
) {
  ignore((is_dir, identity, context))
  abort("unexpected file admission")
}

///|
#cfg(any(target="native", target="wasm"))
impl WatcherBackend for CloseBackend with fn remove_file(_self, _fd, context~) {
  ignore(context)
  abort("unexpected file removal")
}

///|
#cfg(any(target="native", target="wasm"))
fn close_fixture(
  backend : CloseBackend,
  synchronizer : @coroutine.Coroutine,
) -> Watcher {
  {
    backend: Some(backend),
    root_id: { dev_id: 0UL, file_id: 0UL },
    base_path: "unused-controlled-watcher",
    watched: Map([]),
    pending_remove: Set([]),
    ignored_paths: _ => false,
    report_child_event: false,
    synchronize_task: Some(synchronizer),
    retirement_tasks: None,
  }
}

///|
#cfg(any(target="native", target="wasm"))
async test "joined watcher close retains work across canceled and repeated waits" {
  @async.with_timeout(3000, () => {
    let changed = @async.CondVar::Cond()
    let started = Ref(0)
    let cleaning = Ref(0)
    let finished = Ref(0)
    let release = Ref(false)
    fn worker() -> @coroutine.Coroutine {
      @coroutine.spawn(() => {
        defer @coroutine.protect_from_cancel(() => {
          cleaning.val += 1
          changed.broadcast()
          while !release.val {
            changed.wait()
          }
          finished.val += 1
        })
        started.val += 1
        changed.broadcast()
        @async.CondVar::Cond().wait()
      })
    }
    let processor = worker()
    let synchronizer = worker()
    let callers : Array[@coroutine.Coroutine] = []
    defer @coroutine.protect_from_cancel(() => {
      release.val = true
      changed.broadcast()
      for caller in callers {
        caller.cancel()
      }
      processor.cancel()
      synchronizer.cancel()
      ignore(processor.wait())
      ignore(synchronizer.wait())
      for caller in callers {
        ignore(caller.wait())
      }
    })
    while started.val != 2 {
      changed.wait()
    }
    let closes = Ref(0)
    let watcher = close_fixture({ tasks: [processor, processor], closes }, synchronizer)
    watcher.close()
    watcher.close()
    while cleaning.val != 2 {
      changed.wait()
    }
    let entered = Ref(0)
    let returned = Ref(0)
    fn waiter() -> @coroutine.Coroutine {
      let task = @coroutine.spawn(() => {
        entered.val += 1
        changed.broadcast()
        watcher.close_and_wait()
        returned.val += 1
      })
      callers.push(task)
      task
    }
    let canceled = waiter()
    while entered.val != 1 {
      changed.wait()
    }
    canceled.cancel()
    assert_true(canceled.wait() is @coroutine.Cancelled)
    assert_eq(returned.val, 0)
    assert_eq(finished.val, 0)
    let second = waiter()
    let third = waiter()
    while entered.val != 3 {
      changed.wait()
    }
    release.val = true
    changed.broadcast()
    ignore(second.wait())
    ignore(third.wait())
    assert_eq(finished.val, 2)
    assert_eq(returned.val, 2)
    watcher.close_and_wait()
    watcher.close()
    assert_eq(closes.val, 1)
    let refused = try {
      watcher.synchronize_tree(context="controlled close")
      false
    } catch {
      Failure(message) => message == "watcher already closed"
      _ => false
    }
    assert_true(refused)
  })
}

///|
#cfg(any(target="native", target="wasm"))
async test "joined watcher close joins remaining work before reporting the same error" {
  @async.with_timeout(3000, () => {
    let expected : Error = Failure("saved backend failure")
    let failed = @coroutine.spawn(() => raise expected)
    let observed = try {
      ignore(failed.wait())
      None
    } catch {
      error => Some(error)
    }
    assert_true(observed is Some(_))
    let entered = Ref(false)
    let finished = Ref(false)
    let ready = @async.CondVar::Cond()
    let remaining = @coroutine.spawn(() => {
      defer { finished.val = true }
      entered.val = true
      ready.broadcast()
      @async.CondVar::Cond().wait()
    })
    defer @coroutine.protect_from_cancel(() => {
      remaining.cancel()
      ignore(remaining.wait())
    })
    while !entered.val {
      ready.wait()
    }
    let closes = Ref(0)
    let watcher = close_fixture({ tasks: [failed], closes }, remaining)
    for _ in 0..<2 {
      let result = try {
        watcher.close_and_wait()
        None
      } catch {
        error => Some(error)
      }
      assert_true(finished.val)
      assert_true(result is Some(error) && physical_equal(error, expected))
    }
    assert_eq(closes.val, 1)
  })
}
