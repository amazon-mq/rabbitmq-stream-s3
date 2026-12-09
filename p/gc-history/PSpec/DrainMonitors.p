/* Turning the history off leaves no root behind, and deletes no kept root.

   Leaked: once the head has no history, the head is the only root in the
   bucket. A root left below it then is never deleted: the root reaper runs
   only while there is a history, and GC deletes roots only from older epochs.

   Kept: every committed root from the oldest kept root the head records up to
   the head is in the bucket. */
spec DrainClean observes eDrainChanged {
  start state Watching {
    on eDrainChanged do (s: (head: int, recorded: int, live: int, bucket: set[int],
                            committed: set[int])) {
      var r: int;
      if (s.recorded == -1) {
        foreach (r in s.bucket) {
          assert r >= s.head,
            format("Leaked: root {0} is below the head {1}, which has no history", r, s.head);
        }
      } else {
        foreach (r in s.committed) {
          if (r >= s.recorded && r <= s.head) {
            assert r in s.bucket,
              format("Kept violated: deleted root {0}, kept from {1} to {2}", r, s.recorded,
                     s.head);
          }
        }
      }
    }
  }
}
