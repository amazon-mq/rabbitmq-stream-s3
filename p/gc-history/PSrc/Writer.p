/* The replica reader on the writer's node. Each step PUTs its new group objects
   and then commits the root, the order the plugin uses: a rebalance uploads the
   group before the persist that references it. A reset commits an empty root
   first, and groups after it start at or above the new floor. */
machine Writer {
  var store: machine;
  var driver: machine;
  var steps: seq[Step];

  start state Idle {
    entry (init: (store: machine, driver: machine, steps: seq[Step])) {
      store = init.store;
      driver = init.driver;
      steps = init.steps;
    }

    on eWriterRun do {
      var i: int;
      var j: int;
      while (i < sizeof(steps)) {
        j = 0;
        while (j < sizeof(steps[i].puts)) {
          send store, ePutGroup, (from = this, g = steps[i].puts[j]);
          receive { case eAck: { } }
          j = j + 1;
        }
        send store, eCommit, (from = this, root = steps[i].root);
        receive { case eAck: { } }
        i = i + 1;
      }
      send driver, eWriterDone;
    }
  }
}

/* Deletes old roots once the grace period has passed for them. It deletes no
   group objects: GC reclaims those by offset. */
machine Reaper {
  var store: machine;
  var driver: machine;

  start state Idle {
    entry (init: (store: machine, driver: machine)) {
      store = init.store;
      driver = init.driver;
    }

    on eReaperExpire do (n: int) {
      var i: int;
      while (i < n) {
        send store, eExpireOldest, (from = this,);
        receive { case eAck: { } }
        i = i + 1;
      }
      send driver, eReaperDone;
    }
  }
}
