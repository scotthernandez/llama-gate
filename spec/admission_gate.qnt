// Formal executable specification for llama-gate's BasaltAdmissionGate (v0.3.0).
//
// Models src/llama_gate/gate.py:
//   - Token-budget admission (inFlightTokens + estimatedTokens <= TOKEN_BUDGET)
//   - Idle bypass (solo request admitted even if > TOKEN_BUDGET)
//   - Fast-lane bypass (small non-thinking requests capped by FAST_LANE_MAX_CONCURRENCY)
//   - AIMD concurrency clamped to [MIN_CONCURRENCY, MAX_CONCURRENCY]
//   - Background lane cap (MAX_BACKGROUND) and interactive-first priority
//   - Optional peer_busy throttling (halves effective concurrency, blocks queued background)
//   - Queue cancellation/timeout and watchdog stale lease reclamation
//
// NOTE: Keep this spec in sync with src/llama_gate/gate.py (see AGENTS.md and spec/README.md).
module admission_gate {
  type QueueEntry = {
    id: int,
    estimatedTokens: int,
    enqueuedAt: int,
    isBackground: bool,
  }

  type Lease = {
    estimatedTokens: int,
    leasedAt: int,
    isBackground: bool,
    isFastLane: bool,
  }

  // Scaled token units (1 unit = 1K tokens) for compact state-space exploration.
  pure val IDS: Set[int] = Set(1, 2, 3, 4, 5, 6)
  pure val TOKEN_BUDGET: int = 160
  pure val TOKEN_SIZES: Set[int] = Set(4, 20, 80, 180)
  pure val FAST_LANE_MAX_TOKENS: int = 8
  pure val FAST_LANE_MAX_CONCURRENCY: int = 2
  pure val MIN_CONCURRENCY: int = 1
  pure val MAX_CONCURRENCY: int = 4
  pure val MAX_BACKGROUND: int = 1
  pure val WATCHDOG_TTL: int = 5
  pure val QUEUE_TIMEOUT: int = 3

  var currentConcurrency: int
  var inFlightTokens: int
  var backgroundInFlight: int
  var peerBusy: bool
  var waitingQueue: List[QueueEntry]
  var inFlight: int -> Lease
  var clock: int

  // --- Pure helpers ---

  pure def removeAt(xs: List[a], idx: int): List[a] =
    xs.slice(0, idx).concat(xs.slice(idx + 1, xs.length()))

  pure def mapRemove(m: int -> a, k: int): int -> a =
    m.keys().exclude(Set(k)).mapBy(x => m.get(x))

  pure def queueIds(q: List[QueueEntry]): Set[int] =
    q.indices().map(i => q[i].id)

  pure def hasInteractiveWaiting(q: List[QueueEntry]): bool =
    q.indices().exists(i => not(q[i].isBackground))

  pure def sumLeaseTokens(m: int -> Lease): int =
    m.keys().fold(0, (acc, k) => acc + m.get(k).estimatedTokens)

  pure def countFastLane(m: int -> Lease): int =
    m.keys().filter(k => m.get(k).isFastLane).size()

  pure def countBackground(m: int -> Lease): int =
    m.keys().filter(k => m.get(k).isBackground).size()

  pure def maxInt(a: int, b: int): int = if (a >= b) a else b

  // Mirrors BasaltAdmissionGate._can_admit_locked(entry) in src/llama_gate/gate.py
  def canAdmit(idx: int): bool = all {
    idx >= 0,
    idx < waitingQueue.length(),
    val entry = waitingQueue[idx]
    val bgAllowed = not(entry.isBackground and (peerBusy or backgroundInFlight >= MAX_BACKGROUND))
    if (inFlight.keys().size() == 0) {
      // Idle bypass: solo oversized interactive requests still run;
      // background caps (peerBusy / MAX_BACKGROUND) apply even when idle.
      bgAllowed
    } else {
      val effectiveConcurrency =
        if (peerBusy) maxInt(1, currentConcurrency / 2) else currentConcurrency
      all {
        bgAllowed,
        inFlight.keys().size() < effectiveConcurrency,
        inFlightTokens + entry.estimatedTokens <= TOKEN_BUDGET,
        not(entry.isBackground and hasInteractiveWaiting(waitingQueue)),
      }
    }
  }

  def canReclaimStale(reqId: int): bool =
    inFlight.keys().contains(reqId) and (clock - inFlight.get(reqId).leasedAt > WATCHDOG_TTL)

  // --- State transitions ---

  action init = all {
    currentConcurrency' = MIN_CONCURRENCY,
    inFlightTokens' = 0,
    backgroundInFlight' = 0,
    peerBusy' = false,
    waitingQueue' = List(),
    inFlight' = Map(),
    clock' = 0,
  }

  // Mirrors the fast-lane path in BasaltAdmissionGate.acquire():
  // bypasses token_budget and AIMD concurrency, while honoring
  // fast_lane_max_concurrency and background caps (max_background / peer_busy).
  action fastLaneAcquire(reqId: int, estimatedTokens: int, isBackground: bool): bool = all {
    IDS.contains(reqId),
    not(queueIds(waitingQueue).contains(reqId)),
    not(inFlight.keys().contains(reqId)),
    estimatedTokens < FAST_LANE_MAX_TOKENS,
    countFastLane(inFlight) < FAST_LANE_MAX_CONCURRENCY,
    not(isBackground and (peerBusy or backgroundInFlight >= MAX_BACKGROUND)),
    inFlight' = inFlight.put(reqId, {
      estimatedTokens: estimatedTokens,
      leasedAt: clock,
      isBackground: isBackground,
      isFastLane: true,
    }),
    inFlightTokens' = inFlightTokens + estimatedTokens,
    backgroundInFlight' = if (isBackground) backgroundInFlight + 1 else backgroundInFlight,
    currentConcurrency' = currentConcurrency,
    peerBusy' = peerBusy,
    waitingQueue' = waitingQueue,
    clock' = clock,
  }

  action enqueue(reqId: int, estimatedTokens: int, isBackground: bool): bool = all {
    IDS.contains(reqId),
    not(queueIds(waitingQueue).contains(reqId)),
    not(inFlight.keys().contains(reqId)),
    waitingQueue' = waitingQueue.append({
      id: reqId,
      estimatedTokens: estimatedTokens,
      enqueuedAt: clock,
      isBackground: isBackground,
    }),
    currentConcurrency' = currentConcurrency,
    inFlightTokens' = inFlightTokens,
    backgroundInFlight' = backgroundInFlight,
    peerBusy' = peerBusy,
    inFlight' = inFlight,
    clock' = clock,
  }

  action admit(idx: int): bool = all {
    canAdmit(idx),
    val entry = waitingQueue[idx]
    all {
      waitingQueue' = removeAt(waitingQueue, idx),
      inFlight' = inFlight.put(entry.id, {
        estimatedTokens: entry.estimatedTokens,
        leasedAt: clock,
        isBackground: entry.isBackground,
        isFastLane: false,
      }),
      inFlightTokens' = inFlightTokens + entry.estimatedTokens,
      backgroundInFlight' = if (entry.isBackground) backgroundInFlight + 1 else backgroundInFlight,
      currentConcurrency' = currentConcurrency,
      peerBusy' = peerBusy,
      clock' = clock,
    }
  }

  action release(reqId: int): bool = all {
    inFlight.keys().contains(reqId),
    val lease = inFlight.get(reqId)
    all {
      inFlight' = mapRemove(inFlight, reqId),
      inFlightTokens' = inFlightTokens - lease.estimatedTokens,
      backgroundInFlight' =
        if (lease.isBackground and backgroundInFlight > 0) backgroundInFlight - 1
        else backgroundInFlight,
      currentConcurrency' = currentConcurrency,
      peerBusy' = peerBusy,
      waitingQueue' = waitingQueue,
      clock' = clock,
    }
  }

  action cancelQueued(idx: int): bool = all {
    idx >= 0,
    idx < waitingQueue.length(),
    waitingQueue' = removeAt(waitingQueue, idx),
    currentConcurrency' = currentConcurrency,
    inFlightTokens' = inFlightTokens,
    backgroundInFlight' = backgroundInFlight,
    peerBusy' = peerBusy,
    inFlight' = inFlight,
    clock' = clock,
  }

  action timeoutQueued(idx: int): bool = all {
    idx >= 0,
    idx < waitingQueue.length(),
    clock - waitingQueue[idx].enqueuedAt >= QUEUE_TIMEOUT,
    waitingQueue' = removeAt(waitingQueue, idx),
    currentConcurrency' = currentConcurrency,
    inFlightTokens' = inFlightTokens,
    backgroundInFlight' = backgroundInFlight,
    peerBusy' = peerBusy,
    inFlight' = inFlight,
    clock' = clock,
  }

  action reclaimStale(reqId: int): bool = all {
    canReclaimStale(reqId),
    val lease = inFlight.get(reqId)
    all {
      inFlight' = mapRemove(inFlight, reqId),
      inFlightTokens' = inFlightTokens - lease.estimatedTokens,
      backgroundInFlight' =
        if (lease.isBackground and backgroundInFlight > 0) backgroundInFlight - 1
        else backgroundInFlight,
      currentConcurrency' = currentConcurrency,
      peerBusy' = peerBusy,
      waitingQueue' = waitingQueue,
      clock' = clock,
    }
  }

  // Mirrors BasaltAdmissionGate._update_concurrency(itl)
  action aimdUpdate(itlViolation: bool): bool = all {
    currentConcurrency' =
      if (itlViolation) maxInt(MIN_CONCURRENCY, currentConcurrency - 1)
      else if (currentConcurrency < MAX_CONCURRENCY) currentConcurrency + 1
      else currentConcurrency,
    inFlightTokens' = inFlightTokens,
    backgroundInFlight' = backgroundInFlight,
    peerBusy' = peerBusy,
    waitingQueue' = waitingQueue,
    inFlight' = inFlight,
    clock' = clock,
  }

  action setPeerBusy(busy: bool): bool = all {
    peerBusy' = busy,
    currentConcurrency' = currentConcurrency,
    inFlightTokens' = inFlightTokens,
    backgroundInFlight' = backgroundInFlight,
    waitingQueue' = waitingQueue,
    inFlight' = inFlight,
    clock' = clock,
  }

  action tick: bool = all {
    clock' = clock + 1,
    currentConcurrency' = currentConcurrency,
    inFlightTokens' = inFlightTokens,
    backgroundInFlight' = backgroundInFlight,
    peerBusy' = peerBusy,
    waitingQueue' = waitingQueue,
    inFlight' = inFlight,
  }

  action step = {
    val freeIds = IDS.exclude(queueIds(waitingQueue).union(inFlight.keys()))
    any {
      all {
        freeIds.size() > 0,
        nondet reqId = freeIds.oneOf()
        nondet isBg = Set(false, true).oneOf()
        fastLaneAcquire(reqId, 4, isBg),
      },
      all {
        freeIds.size() > 0,
        nondet reqId = freeIds.oneOf()
        nondet tokens = TOKEN_SIZES.oneOf()
        nondet isBg = Set(false, true).oneOf()
        enqueue(reqId, tokens, isBg),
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
        nondet violation = Set(false, true).oneOf()
        aimdUpdate(violation)
      },
      {
        nondet busy = Set(false, true).oneOf()
        setPeerBusy(busy)
      },
      tick,
    }
  }

  // --- Core structural & accounting safety invariants (checked in CI) ---

  val nonNegativeCountersInv: bool = all {
    inFlightTokens >= 0,
    backgroundInFlight >= 0,
  }

  val tokenConservationInv: bool =
    inFlightTokens == sumLeaseTokens(inFlight)

  val backgroundConservationInv: bool =
    backgroundInFlight == countBackground(inFlight)

  val aimdBoundsInv: bool = all {
    currentConcurrency >= MIN_CONCURRENCY,
    currentConcurrency <= MAX_CONCURRENCY,
  }

  val fastLaneCapInv: bool =
    countFastLane(inFlight) <= FAST_LANE_MAX_CONCURRENCY

  val queueDisjointnessInv: bool = all {
    queueIds(waitingQueue).size() == waitingQueue.length(),
    queueIds(waitingQueue).intersect(inFlight.keys()).size() == 0,
  }

  // Idle deadlock freedom: when completely idle, an admissible head request can run.
  val progressEnabledInv: bool =
    (inFlight.keys().size() == 0 and waitingQueue.length() > 0 and
      (not(waitingQueue[0].isBackground) or (not(peerBusy) and backgroundInFlight < MAX_BACKGROUND)))
      implies canAdmit(0)

  val strictBackgroundCapInv: bool =
    backgroundInFlight <= MAX_BACKGROUND

  val safetyInv: bool = all {
    nonNegativeCountersInv,
    tokenConservationInv,
    backgroundConservationInv,
    aimdBoundsInv,
    fastLaneCapInv,
    strictBackgroundCapInv,
    queueDisjointnessInv,
    progressEnabledInv,
  }

  // --- Executable scenario tests (quint test) ---

  run idleBypassOversizedTest = {
    init
      .then(enqueue(1, 180, false))
      .expect(canAdmit(0))
      .then(admit(0))
      .expect(inFlightTokens == 180 and safetyInv)
      .then(enqueue(2, 20, false))
      .expect(not(canAdmit(0)))
      .then(release(1))
      .then(admit(0))
      .expect(inFlightTokens == 20 and safetyInv)
  }

  run tokenBudgetAndAimdTest = {
    init
      .then(aimdUpdate(false))
      .expect(currentConcurrency == 2)
      .then(enqueue(1, 80, false))
      .then(admit(0))
      .then(enqueue(2, 80, false))
      .then(admit(0))
      .expect(inFlightTokens == 160 and inFlight.keys().size() == 2)
      .then(enqueue(3, 20, false))
      .expect(not(canAdmit(0)))
      .then(aimdUpdate(true))
      .expect(currentConcurrency == 1 and safetyInv)
  }

  run peerBusyBlocksBackgroundAndHalvesConcurrencyTest = {
    init
      .then(aimdUpdate(false))
      .then(aimdUpdate(false))
      .then(aimdUpdate(false))
      .expect(currentConcurrency == 4)
      .then(setPeerBusy(true))
      .then(enqueue(1, 20, false))
      .then(admit(0))
      .then(enqueue(2, 20, true))
      .expect(not(canAdmit(0)))
      .then(enqueue(3, 20, false))
      .then(admit(1))
      .expect(inFlight.keys().size() == 2)
      .then(enqueue(4, 20, false))
      .expect(not(canAdmit(1)) and safetyInv)
  }

  run watchdogReclaimReleasesTokensTest = {
    init
      .then(enqueue(1, 80, true))
      .then(admit(0))
      .expect(inFlightTokens == 80 and backgroundInFlight == 1)
      .then(tick)
      .then(tick)
      .then(tick)
      .then(tick)
      .then(tick)
      .expect(not(canReclaimStale(1)))
      .then(tick)
      .then(reclaimStale(1))
      .expect(inFlightTokens == 0 and backgroundInFlight == 0 and safetyInv)
  }

  run fastLaneRespectsConcurrencyCeilingTest = {
    init
      .then(fastLaneAcquire(1, 4, false))
      .then(fastLaneAcquire(2, 4, false))
      .expect(countFastLane(inFlight) == 2 and inFlightTokens == 8 and safetyInv)
      .then(release(1))
      .then(fastLaneAcquire(3, 4, false))
      .expect(countFastLane(inFlight) == 2 and safetyInv)
  }
}
