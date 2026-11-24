const Test = require('thunk-test')
const assert = require('assert')
const v8 = require('v8')
const vm = require('vm')
const Mux = require('rubico/monad/Mux')
const raceAsyncIterators = require('./internal/raceAsyncIterators')
const DynamoStream = require('./DynamoStream')
const Dynamo = require('./Dynamo')
const ClaimyrFakeDynamoStreams = require('./ClaimyrFakeDynamoStreams')

// Claimyr's 0.29.19 change to DynamoStream: a record is no longer kept once the stream has handed it on. Up to 0.29.18
// the shard readers were merged with rubico's Mux.race, which kept every value it had yielded for as long as any other
// entry of the race was still waiting, and the safety listing waits 5 minutes: a reader catching up through, or tailing,
// a day of bulk writes held every record of those 5 minutes and ran out of heap (stream-hub 0.0.1 on 2026-11-23, from
// 17:10 PT, after 755,000 writes to three community tables in 8 minutes). The merge is internal/raceAsyncIterators.js.
//
// What is still held is counted exactly: the test keeps only a WeakRef to each record and runs the garbage collector,
// so a record counts as held when something other than the test still reaches it. No network: the stream reads the
// in-memory DynamoDB Streams of ClaimyrFakeDynamoStreams.js.

v8.setFlagsFromString('--expose_gc')
const gc = vm.runInNewContext('gc')

const sleep = ms => new Promise(resolve => setTimeout(resolve, ms))

// a WeakRef is cleared only after the job that made it ends, so collect between turns of the event loop
const collect = async function () {
  for (let i = 0; i < 3; i += 1) {
    await sleep(0)
    gc()
  }
}

const held = refs => refs.filter(ref => ref.deref() != null).length

const drain = async function (iterator) {
  const values = []
  for (;;) {
    const { value, done } = await iterator.next()
    if (done) {
      return values
    }
    values.push(value)
  }
}

const generate = (values, ms = 0) => (async function* () {
  for (const value of values) {
    if (ms > 0) {
      await sleep(ms)
    }
    yield value
  }
})()

// reads `count` values of a fast iterator raced with one that waits a minute, keeping only a WeakRef to each; how
// many the race still holds afterwards
const heldWhileOneWaits = async function (race, count) {
  let timer = null
  const waiting = (async function* () {
    await new Promise(resolve => {
      timer = setTimeout(resolve, 60000)
    })
    yield 'late'
  })()
  const fast = (async function* () {
    for (let i = 0; i < count; i += 1) {
      yield { i, payload: Buffer.alloc(1024) }
    }
  })()
  const iterator = race([fast, waiting])
  const refs = []
  for (let i = 0; i < count; i += 1) {
    const { value } = await iterator.next()
    refs.push(new WeakRef(value))
  }
  await collect()
  const count_ = held(refs)
  clearTimeout(timer)
  return count_
}

// a DynamoStream built by its own constructor, whose AWS calls answer from the fake
const FakeStream = function (fake, options = {}) {
  const describeTable = Dynamo.prototype.describeTable
  Dynamo.prototype.describeTable = async () => ({
    Table: { StreamSpecification: { StreamEnabled: true, StreamViewType: 'NEW_AND_OLD_IMAGES' } },
  })
  try {
    return fake.attach(new DynamoStream({
      table: fake.table, getRecordsInterval: 5, region: 'us-west-1', ...options,
    }))
  } finally {
    Dynamo.prototype.describeTable = describeTable
  }
}

const test = new Test('Claimyr DynamoStream keeps no record it has handed on', async function () {
  { // the merge yields every value of every iterator, in the order their next() settles, and ends when all have
    const values = await drain(raceAsyncIterators([generate([10, 20], 5), generate([1, 2, 3])]))
    assert.deepEqual(values, [1, 2, 3, 10, 20])
    const late = (async function* () {
      yield 1
      await sleep(15)
      yield 30
    })()
    assert.deepEqual(await drain(raceAsyncIterators([generate([10, 20], 5), late])), [1, 10, 20, 30])
    assert.deepEqual(await drain(raceAsyncIterators([])), [])
    assert.deepEqual(await drain(raceAsyncIterators([generate([]), generate([7])])), [7])
    // a race is an entry of another, as DynamoStream nests them when it finds new shards and sets child timers
    const nested = raceAsyncIterators([generate(['child'], 5), raceAsyncIterators([generate(['a', 'b'])])])
    assert.deepEqual(await drain(nested), ['a', 'b', 'child'])
    // once ended it stays ended
    const ended = raceAsyncIterators([generate([1])])
    await drain(ended)
    assert.deepEqual(await ended.next(), { value: undefined, done: true })
    assert.equal(ended[Symbol.asyncIterator](), ended)
  }

  { // an iterator that fails ends the race's next() with its error, after what it gave before
    const failing = (async function* () {
      yield 'before'
      throw new Error('shard read failed')
    })()
    const race = raceAsyncIterators([failing])
    assert.deepEqual(await race.next(), { value: 'before', done: false })
    await assert.rejects(race.next(), /shard read failed/)
    // a next() that throws as it is called is the same
    const throwing = { next() { throw new Error('thrown at once') } }
    await assert.rejects(raceAsyncIterators([throwing]).next(), /thrown at once/)
  }

  { // with one entry waiting a minute, the merge holds none of what it handed on; Mux.race held them all
    const count = 2000
    assert(await heldWhileOneWaits(raceAsyncIterators, count) <= 1)
    const muxHeld = await heldWhileOneWaits(Mux.race, count)
    assert(muxHeld >= count - 1, `Mux.race held ${muxHeld} of ${count}: the test no longer sees the defect it guards`)
  }

  { // the stream itself: 3,000 records read while the safety listing waits its 5 minutes, none held after
    const fake = new ClaimyrFakeDynamoStreams({ table: 'test_memory' })
    const shards = ['shardId-a', 'shardId-b', 'shardId-c']
    for (const shardId of shards) {
      fake.addShard(shardId)
    }
    for (let i = 0; i < 3000; i += 1) {
      fake.put(shards[i % 3], { id: `r${i}`, text: `${i} `.padEnd(1024, 'x') })
    }
    // from the start of each shard, as the stream hub reads (a stream starts at LATEST by default)
    const stream = FakeStream(fake, { shardIteratorType: 'TRIM_HORIZON' })
    assert.equal(stream.shardUpdatePeriod, 300000)
    const iterator = stream[Symbol.asyncIterator]()
    const refs = []
    const seen = new Set()
    for (let i = 0; i < 3000; i += 1) {
      const { value } = await iterator.next()
      seen.add(value.dynamodb.NewImage.id.S)
      refs.push(new WeakRef(value))
    }
    assert.equal(seen.size, 3000)
    await collect()
    const stillHeld = held(refs)
    assert(stillHeld <= 3, `the stream still holds ${stillHeld} of the 3000 records it handed on`)
    // and it reads on: a record written now arrives
    fake.put('shardId-b', { id: 'after', text: 'after' })
    const { value } = await iterator.next()
    assert.equal(value.dynamodb.NewImage.id.S, 'after')
    stream.close()
    const closing = Date.now()
    assert.deepEqual(await iterator.next(), { value: undefined, done: true })
    assert(Date.now() - closing < 200, `${Date.now() - closing} ms to close`)
  }
}).case()

if (process.argv[1] == __filename) {
  test()
}

module.exports = test
