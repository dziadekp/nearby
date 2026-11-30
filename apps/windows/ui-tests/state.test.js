const test = require('node:test');
const assert = require('node:assert');
const S = require('../ui/state.js');

const sending = () => S.addRow([], S.newRow('a1', 'Alpha', 'doc.pdf', 'waiting'));

test('hundred percent is not sent', () => {
  let rows = S.applyEvent(sending(), { kind: 'progress', send_id: 'a1', done: 10, total: 10 });
  assert.strictEqual(rows[0].state, 'sending');
  assert.strictEqual(S.rowWords(rows[0]), 'Finishing...');
  rows = S.applyEvent(sending(), { kind: 'progress', send_id: 'a1', done: 45, total: 100 });
  assert.strictEqual(S.rowWords(rows[0]), 'Sending 45%');
});

test('late progress does not reopen a sent row', () => {
  let rows = S.applyEvent(sending(), { kind: 'sent', send_id: 'a1', peer: 'p' });
  rows = S.applyEvent(rows, { kind: 'progress', send_id: 'a1', done: 1, total: 10 });
  assert.strictEqual(rows[0].state, 'sent');
  rows = S.applyEvent(rows, { kind: 'failed', send_id: 'a1', reason: 'x' });
  assert.strictEqual(rows[0].state, 'sent');
});

test('only a sent event makes sent', () => {
  for (const e of [
    { kind: 'progress', send_id: 'a1', done: 5, total: 5 },
    { kind: 'failed', send_id: 'a1', reason: 'no' },
    { kind: 'blocked', send_id: 'a1', reason: 'changed' },
    { kind: 'expired', send_id: 'a1' },
    { kind: 'skipped', send_id: 'a1', paths: ['x'] },
    { kind: 'peers_changed' },
  ]) {
    assert.notStrictEqual(S.applyEvent(sending(), e)[0].state, 'sent');
  }
  assert.strictEqual(S.applyEvent(sending(), { kind: 'sent', send_id: 'a1' })[0].state, 'sent');
});

test('unknown id makes an Earlier send row', () => {
  const rows = S.applyEvent([], { kind: 'progress', send_id: 'zz', done: 1, total: 4 });
  assert.strictEqual(rows.length, 1);
  assert.strictEqual(rows[0].label, 'Earlier send');
  assert.strictEqual(rows[0].sendId, 'zz');
});

test('labelFor words', () => {
  assert.strictEqual(S.labelFor(['C:\\docs\\a.txt']), 'a.txt');
  assert.strictEqual(S.labelFor(['/x/a.txt', '/x/b.txt', '/x/c.txt']), 'a.txt and 2 more');
});

test('skipped note handles both slashes', () => {
  const rows = S.applyEvent(sending(), { kind: 'skipped', send_id: 'a1', paths: ['C:\\a\\b.txt', '/q/r.txt'] });
  assert.strictEqual(rows[0].note, 'Left out: b.txt, r.txt');
});

test('words for every state', () => {
  const w = (state, extra) => S.rowWords(Object.assign(S.newRow('i', 'Alpha', 'l', state), extra));
  assert.strictEqual(w('waiting'), 'Waiting for Alpha');
  assert.strictEqual(w('sending'), 'Sending...');
  assert.strictEqual(w('failed', { reason: 'offline' }), 'Failed: offline');
  assert.strictEqual(w('blocked', { reason: 'changed' }), 'Stopped: the file changed');
  assert.strictEqual(w('blocked', { reason: 'missing' }), 'Stopped: the file is gone');
  assert.strictEqual(w('expired'), 'Expired after 7 days. Your files are untouched.');
});

test('capped at 20 rows, newest first', () => {
  let rows = [];
  for (let i = 0; i < 25; i++) rows = S.addRow(rows, S.newRow('id' + i, 'A', 'l', 'waiting'));
  assert.strictEqual(rows.length, 20);
  assert.strictEqual(rows[0].sendId, 'id24');
});

test('a hostile name stays plain data', () => {
  const name = '<img src=x onerror=alert(1)>';
  const rows = S.addRow([], S.newRow('h', name, name, 'waiting'));
  assert.strictEqual(rows[0].label, name);
  assert.strictEqual(S.rowWords(rows[0]), 'Waiting for ' + name);
});

test('receipt before command reply remains delivered and gets correct metadata', () => {
  let rows = S.applyEvent([], {kind:'sent', send_id:'race'});
  rows = S.registerSend(rows, 'race', 'Original recipient', 'notes.pdf');
  assert.strictEqual(rows[0].state, 'sent');
  assert.strictEqual(rows[0].peerName, 'Original recipient');
  assert.strictEqual(rows[0].label, 'notes.pdf');
});
test('reply before receipt also completes and progress is preserved on metadata merge', () => {
  let rows = S.registerSend([], 'id', 'PC', 'file');
  rows = S.applyEvent(rows, {kind:'progress',send_id:'id',done:4,total:8});
  rows = S.registerSend(rows, 'id', 'PC', 'file');
  assert.strictEqual(rows[0].done, 4);
  assert.strictEqual(S.applyEvent(rows,{kind:'sent',send_id:'id'})[0].state,'sent');
});
test('queue snapshot cannot regress a receipt and restored metadata survives', () => {
  const items=[{id:'id',to:'pc',state:'waiting',names:['notes.pdf'],total_bytes:123,created:50,expires:500}];
  const restored=S.reconcileWaiting([],items,()=> 'PC');
  assert.strictEqual(restored[0].label,'notes.pdf');
  assert.strictEqual(restored[0].total,123);
  assert.strictEqual(restored[0].expires,500);
  const delivered=S.applyEvent(restored,{kind:'sent',send_id:'id'});
  assert.strictEqual(S.reconcileWaiting(delivered,items,()=> 'PC')[0].state,'sent');
});

test('sizes read like File Explorer and counts agree with their noun', () => {
  const S = require('../ui/state.js');
  assert.equal(S.sizeWords(0), '0 bytes');
  assert.equal(S.sizeWords(1023), '1023 bytes');
  assert.equal(S.sizeWords(48211), '47 KB');
  assert.equal(S.sizeWords(49519439), '47 MB');
  assert.equal(S.sizeWords(2 * 1024 * 1024 * 1024 + 300 * 1024 * 1024), '2.3 GB');
  assert.equal(S.countWords(1), '1 item');
  assert.equal(S.countWords(3), '3 items');
});
