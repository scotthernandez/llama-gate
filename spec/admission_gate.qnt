// Formal executable specification for llama-gate's DynamicAdmissionGate.
//
// Models concurrent small-slot admission, solitary deep-turn exclusion,
// FIFO anti-starvation, queue cancellation/timeout, watchdog lease reclamation,
// and non-preemptive upstream /slots topology resizing.
module admission_gate {
  type QueueEntry = {
    id: int,
    isDeep: bool,
    enqueuedAt: int,
  }

  type Lease = {
    isDeep: bool,
    leasedAt: int,
  }

  type AdmitRecord = {
    id: int,
    isDeep: bool,
    skippedDeep: bool,
  }

  pure val IDS: Set[int] = Set(1, 2, 3, 4, 5, 6)
  pure val WATCHDOG_TTL: int = 5
  pure val QUEUE_TIMEOUT: int = 3

  var maxParallelSmall: int
  var activeSmall: int
  var activeDeep: int
  var waitingQueue: List[QueueEntry]
  var inFlight: int -> Lease
  var clock: int
  var admittedLog: List[AdmitRecord]

  // --- Pure helpers ---

  pure def removeAt(xs: List[a], idx: int): List[a] =
    xs.slice(0, idx).concat(xs.slice(idx + 1, xs.length()))

  pure def mapRemove(m: int -> a, k: int): int -> a =
    m.keys().exclude(Set(k)).mapBy(x => m.get(x))

  pure def hasDeepAhead(q: List[QueueEntry], idx: int): bool =
    q.slice(0, idx).indices().exists(i => q[i].isDeep)

  pure def queueIds(q: List[QueueEntry]): Set[int] =
    q.indices().map(i => q[i].id)

  // Mirrors DynamicAdmissionGate._can_admit_locked(idx) in src/llama_gate/gate.py
  def canAdmit(idx: int): bool = all {
    idx >= 0,
    idx < waitingQueue.length(),
    if (waitingQueue[idx].isDeep) all {
      idx == 0,
      activeDeep == 0,
      activeSmall == 0,
    } else all {
      activeDeep == 0,
      activeSmall < maxParallelSmall,
      not(hasDeepAhead(waitingQueue, idx)),
    }
  }

  // --- State transitions ---

  action init = all {
    maxParallelSmall' = 2,
    activeSmall' = 0,
    activeDeep' = 0,
    waitingQueue' = List(),
    inFlight' = Map(),
    clock' = 0,
    admittedLog' = List(),
  }

  action enqueue(reqId: int, isDeep: bool): bool = all {
    IDS.contains(reqId),
    not(queueIds(waitingQueue).contains(reqId)),
    not(inFlight.keys().contains(reqId)),
    waitingQueue' = waitingQueue.append({ id: reqId, isDeep: isDeep, enqueuedAt: clock }),
    maxParallelSmall' = maxParallelSmall,
    activeSmall' = activeSmall,
    activeDeep' = activeDeep,
    inFlight' = inFlight,
    clock' = clock,
    admittedLog' = admittedLog,
  }

  action admit(idx: int): bool = all {
    canAdmit(idx),
    val entry = waitingQueue[idx]
    val skipped = not(entry.isDeep) and hasDeepAhead(waitingQueue, idx)
    all {
      waitingQueue' = removeAt(waitingQueue, idx),
      activeDeep' = if (entry.isDeep) activeDeep + 1 else activeDeep,
      activeSmall' = if (entry.isDeep) activeSmall else activeSmall + 1,
      inFlight' = inFlight.put(entry.id, { isDeep: entry.isDeep, leasedAt: clock }),
      admittedLog' = admittedLog.append({ id: entry.id, isDeep: entry.isDeep, skippedDeep: skipped }),
      maxParallelSmall' = maxParallelSmall,
      clock' = clock,
    }
  }

  action release(reqId: int): bool = all {
    inFlight.keys().contains(reqId),
    val lease = inFlight.get(reqId)
    all {
      inFlight' = mapRemove(inFlight, reqId),
      activeDeep' = if (lease.isDeep and activeDeep > 0) activeDeep - 1 else activeDeep,
      activeSmall' = if (not(lease.isDeep) and activeSmall > 0) activeSmall - 1 else activeSmall,
      maxParallelSmall' = maxParallelSmall,
      waitingQueue' = waitingQueue,
      clock' = clock,
      admittedLog' = admittedLog,
    }
  }

  action cancelQueued(idx: int): bool = all {
    idx >= 0,
    idx < waitingQueue.length(),
    waitingQueue' = removeAt(waitingQueue, idx),
    maxParallelSmall' = maxParallelSmall,
    activeSmall' = activeSmall,
    activeDeep' = activeDeep,
    inFlight' = inFlight,
    clock' = clock,
    admittedLog' = admittedLog,
  }

  action timeoutQueued(idx: int): bool = all {
    idx >= 0,
    idx < waitingQueue.length(),
    clock - waitingQueue[idx].enqueuedAt >= QUEUE_TIMEOUT,
    waitingQueue' = removeAt(waitingQueue, idx),
    maxParallelSmall' = maxParallelSmall,
    activeSmall' = activeSmall,
    activeDeep' = activeDeep,
    inFlight' = inFlight,
    clock' = clock,
    admittedLog' = admittedLog,
  }

  def canReclaimStale(reqId: int): bool =
    inFlight.keys().contains(reqId) and (clock - inFlight.get(reqId).leasedAt > WATCHDOG_TTL)

  action reclaimStale(reqId: int): bool = all {
    canReclaimStale(reqId),
    val lease = inFlight.get(reqId)
    all {
      inFlight' = mapRemove(inFlight, reqId),
      activeDeep' = if (lease.isDeep and activeDeep > 0) activeDeep - 1 else activeDeep,
      activeSmall' = if (not(lease.isDeep) and activeSmall > 0) activeSmall - 1 else activeSmall,
      maxParallelSmall' = maxParallelSmall,
      waitingQueue' = waitingQueue,
      clock' = clock,
      admittedLog' = admittedLog,
    }
  }

  action discoverTopology(newSlots: int): bool = all {
    newSlots >= 1,
    maxParallelSmall' = newSlots,
    activeSmall' = activeSmall,
    activeDeep' = activeDeep,
    waitingQueue' = waitingQueue,
    inFlight' = inFlight,
    clock' = clock,
    admittedLog' = admittedLog,
  }

  action tick: bool = all {
    clock' = clock + 1,
    maxParallelSmall' = maxParallelSmall,
    activeSmall' = activeSmall,
    activeDeep' = activeDeep,
    waitingQueue' = waitingQueue,
    inFlight' = inFlight,
    admittedLog' = admittedLog,
  }

  action step = {
    val freeIds = IDS.exclude(queueIds(waitingQueue).union(inFlight.keys()))
    any {
      all {
        freeIds.size() > 0,
        nondet reqId = freeIds.oneOf()
        nondet isDeep = Set(false, true).oneOf()
        enqueue(reqId, isDeep),
      },
      all {
        waitingQueue.length() > 0,
        nondet idx = waitingQueue.indices().oneOf()
        admit(idx),
      },
      all {
        inFlight.keys().size() > 0,
        nondet reqId = inFlight.keys().oneOf()
        release(reqId),
      },
      all {
        waitingQueue.length() > 0,
        nondet idx = waitingQueue.indices().oneOf()
        cancelQueued(idx),
      },
      all {
        waitingQueue.length() > 0,
        nondet idx = waitingQueue.indices().oneOf()
        timeoutQueued(idx),
      },
      all {
        inFlight.keys().size() > 0,
        nondet reqId = inFlight.keys().oneOf()
        reclaimStale(reqId),
      },
      {
        nondet slots = Set(1, 2, 3, 4).oneOf()
        discoverTopology(slots)
      },
      tick,
    }
  }

  // --- Safety invariants ---

  // LG-ADM-02: Deep turns run alone; never overlap with small turns or other deep turns.
  val mutualExclusionInv: bool = all {
    activeDeep <= 1,
    not(activeDeep > 0 and activeSmall > 0),
  }

  val nonNegativeCountersInv: bool = all {
    activeSmall >= 0,
    activeDeep >= 0,
  }

  // Counters match active leases tracked in inFlight.
  val leaseConservationInv: bool = all {
    activeDeep == inFlight.keys().filter(k => inFlight.get(k).isDeep).size(),
    activeSmall == inFlight.keys().filter(k => not(inFlight.get(k).isDeep)).size(),
  }

  // Queue entries have distinct IDs and never collide with inFlight leases.
  val queueDisjointnessInv: bool = all {
    queueIds(waitingQueue).size() == waitingQueue.length(),
    queueIds(waitingQueue).intersect(inFlight.keys()).size() == 0,
  }

  // LG-ADM-03: No small turn ever skips ahead of an older queued deep turn.
  val noStarvationBypassInv: bool =
    admittedLog.indices().forall(i => not(admittedLog[i].skippedDeep))

  // Deadlock freedom at idle: whenever all slots are free and queue is non-empty, head can run.
  val progressEnabledInv: bool =
    (activeDeep == 0 and activeSmall == 0 and waitingQueue.length() > 0) implies canAdmit(0)

  val safetyInv: bool = all {
    mutualExclusionInv,
    nonNegativeCountersInv,
    leaseConservationInv,
    queueDisjointnessInv,
    noStarvationBypassInv,
    progressEnabledInv,
  }

  // --- Executable scenario tests (quint test) ---

  run smallConcurrencyTest = {
    init
      .then(enqueue(1, false))
      .then(admit(0))
      .then(enqueue(2, false))
      .then(admit(0))
      .expect(activeSmall == 2 and activeDeep == 0)
      .then(enqueue(3, false))
      .expect(not(canAdmit(0)))
      .then(release(1))
      .then(admit(0))
      .expect(activeSmall == 2 and safetyInv)
  }

  run deepIsolationAndAntiStarvationTest = {
    init
      .then(enqueue(1, false))
      .then(admit(0))
      .then(enqueue(2, true))
      .then(enqueue(3, false))
      .expect(not(canAdmit(0)) and not(canAdmit(1)))
      .then(release(1))
      .expect(not(canAdmit(1)))
      .then(admit(0))
      .expect(activeDeep == 1 and activeSmall == 0)
      .expect(not(canAdmit(0)))
      .then(release(2))
      .then(admit(0))
      .expect(activeSmall == 1 and activeDeep == 0 and safetyInv)
  }

  run cancelDeepUnblocksSmallTest = {
    init
      .then(enqueue(1, false))
      .then(admit(0))
      .then(enqueue(2, true))
      .then(enqueue(3, false))
      .expect(not(canAdmit(1)))
      .then(cancelQueued(0))
      .then(admit(0))
      .expect(activeSmall == 2 and safetyInv)
  }

  run watchdogReclaimTest = {
    init
      .then(enqueue(1, true))
      .then(admit(0))
      .expect(activeDeep == 1)
      .then(tick)
      .then(tick)
      .then(tick)
      .then(tick)
      .then(tick)
      .expect(not(canReclaimStale(1)))
      .then(tick)
      .then(reclaimStale(1))
      .expect(activeDeep == 0 and inFlight.keys().size() == 0 and safetyInv)
  }

  run topologyShrinkNonPreemptionTest = {
    init
      .then(discoverTopology(4))
      .then(enqueue(1, false))
      .then(admit(0))
      .then(enqueue(2, false))
      .then(admit(0))
      .then(enqueue(3, false))
      .then(admit(0))
      .expect(activeSmall == 3)
      .then(discoverTopology(2))
      .expect(activeSmall == 3 and maxParallelSmall == 2 and safetyInv)
      .then(enqueue(4, false))
      .expect(not(canAdmit(0)))
      .then(release(1))
      .expect(not(canAdmit(0)))
      .then(release(2))
      .then(admit(0))
      .expect(activeSmall == 2 and safetyInv)
  }
}
