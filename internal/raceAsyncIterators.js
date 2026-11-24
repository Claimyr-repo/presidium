/**
 * @name raceAsyncIterators
 *
 * @synopsis
 * ```coffeescript [specscript]
 * raceAsyncIterators(iterators Array<AsyncIterator>) -> AsyncIterator
 * ```
 *
 * @description
 * One async iterator over several: each value as its iterator gives it, in the order the iterators' `next()` settle.
 * An iterator that ends leaves the race; the race ends once every iterator has. One iterator's `next()` that rejects
 * throws out of the race's `next()`. The race is itself an async iterator, so one race can be an entry of another.
 * `next()` is called one at a time, as `for await` and DynamoStream call it.
 *
 * It takes the place of rubico's `Mux.race` in DynamoStream, which kept every value it had yielded for as long as
 * any other entry of the race was still waiting. `Mux.race` awaits `Promise.race` over the same set of pending promises
 * once per value, and each `Promise.race` leaves a reaction on every promise still pending; that reaction holds the
 * race's result, the value just yielded. In DynamoStream one entry is the shard listing's timer, which waits 5 minutes,
 * so every record read in those 5 minutes stayed in memory after the caller had dropped it: about 6 KB a record. A reader
 * catching up through a day of bulk writes, or tailing one, ran out of heap (stream-hub 0.0.1, 2026-11-23 17:10 PT:
 * 755,000 writes to three community tables in 8 minutes ended it, and each restart ended 7 s later reading them again).
 *
 * Here each pending `next()` gets one reaction, made when it is asked for, and a settled one waits in `ready` only until
 * it is handed on, so what the race holds is at most one value an iterator. The wait for the next settled entry is a
 * promise of its own each time, held by nothing else.
 */
const raceAsyncIterators = function (iterators) {
  const ready = [] // settled next() calls not handed on yet: { iterator, result } | { failed: true, error }
  let pending = 0
  let wake = null

  const settle = entry => {
    pending -= 1
    ready.push(entry)
    if (wake != null) {
      const resolve = wake
      wake = null
      resolve()
    }
  }

  const pull = iterator => {
    pending += 1
    let next = null
    try {
      next = Promise.resolve(iterator.next())
    } catch (error) {
      next = Promise.reject(error)
    }
    next.then(
      result => settle({ iterator, result }),
      error => settle({ failed: true, error }),
    )
  }

  for (const iterator of iterators) {
    pull(iterator)
  }

  return {
    [Symbol.asyncIterator]() {
      return this
    },

    async next() {
      for (;;) {
        while (ready.length > 0) {
          const entry = ready.shift()
          if (entry.failed) {
            throw entry.error
          }
          if (!entry.result.done) {
            pull(entry.iterator) // asked for before its value is handed on, as Mux.race did
            return { value: entry.result.value, done: false }
          }
        }
        if (pending == 0) {
          return { value: undefined, done: true }
        }
        await new Promise(resolve => {
          wake = resolve
        })
      }
    },
  }
}

module.exports = raceAsyncIterators
