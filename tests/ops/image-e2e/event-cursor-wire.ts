// Synthetic loopback only. Forward PG frames, never log SQL, parameters or payloads.
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { connect, createServer, type Socket } from 'node:net';

async function* frames(socket: Socket, startup: boolean) {
  let bytes = Buffer.alloc(0);
  for await (const chunk of socket) {
    bytes = Buffer.concat([bytes, chunk]);
    while (bytes.length >= 5) {
      const offset = startup ? 0 : 1;
      const size = offset + bytes.readUInt32BE(offset);
      assert(size >= 4 && size <= 16 << 20);
      if (bytes.length < size) break;
      const frame = bytes.subarray(0, size);
      bytes = bytes.subarray(size);
      startup = false;
      yield frame;
    }
  }
}

async function holdCursor() {
  const p = spawn('docker', ['exec', '-i', 'image-e2e-postgres', 'psql', '-XqAt', '-v', 'ON_ERROR_STOP=1',
    '-U', 'token_center', '-d', 'token_center_test'], {stdio:['pipe','pipe','ignore']});
  const done = once(p,'close');
  p.stdin.write(`BEGIN; SET LOCAL lock_timeout='5s'; SET LOCAL idle_in_transaction_session_timeout='75s';
    SELECT pg_advisory_xact_lock(${0x4d544345},1); SELECT 'held';\n`);
  let ready = '';
  for await (const chunk of p.stdout.iterator({destroyOnReturn:false})) {
    ready += chunk;
    if (ready.includes('held\n')) break;
  }
  assert.equal(ready.trim(),'held');
  return async () => {
    if (!p.stdin.writableEnded) p.stdin.end('ROLLBACK;\n');
    assert.equal((await done)[0],0);
  };
}

export async function exercise<T>(mode: 'retry'|'lost', invoke: (port:number)=>Promise<T>) {
  const unlock = mode === 'retry' ? await holdCursor() : null;
  const sockets = new Set<Socket>();
  const counts = { cursor_rollbacks:0, finished_commits:0, lost_commit_replies:0, post_loss_commands:0 };
  let fault = false;
  const server = createServer(front => {
    const back = connect(5432,'127.0.0.1');
    for (const s of [front,back]) {
      s.setNoDelay(true);
      sockets.add(s);
      s.on('close',()=>sockets.delete(s));
      s.on('error',()=>{ front.destroy(); back.destroy(); });
    }
    let cursor = false, finish = false;
    const forward = async () => {
      let first = true;
      for await (const frame of frames(front,true)) {
        const type = String.fromCharCode(frame[0]);
        if (!first && counts.lost_commit_replies && ['P','B','Q','E'].includes(type)) counts.post_loss_commands++;
        if (!first && type === 'P') {
          const start = frame.indexOf(0,5)+1;
          const sql = frame.toString('utf8',start,frame.indexOf(0,start)).replace(/\s/g,'');
          if (sql === 'SELECTpg_try_advisory_xact_lock($1,$2)') cursor = true;
          if (sql.startsWith('UPDATEproxy_operational_terminalsSETfinished_event_pending=0,') ||
              sql.startsWith('UPDATErequest_record_locatorsSETfinished_event_envelope_json=NULLWHERE')) finish = true;
        }
        first = false;
        back.write(frame);
      }
      back.end();
    };
    const receive = async () => {
      for await (const frame of frames(back,false)) {
        if (frame[0] === 67) { // CommandComplete
          const tag = frame.toString('ascii',5,frame.length-1);
          if (tag === 'ROLLBACK' && cursor) {
            assert(unlock && !finish);
            counts.cursor_rollbacks++;
            // The real publisher already rolled back. Release before ACK, not by a timer.
            await unlock();
          }
          if (tag === 'COMMIT' && finish) {
            counts.finished_commits++;
            if (mode === 'lost' && !counts.lost_commit_replies) {
              counts.lost_commit_replies++;
              front.destroy();
              back.destroy();
              return;
            }
          }
          if (tag === 'COMMIT' || tag === 'ROLLBACK') cursor = finish = false;
        }
        front.write(frame);
      }
      front.end();
    };
    Promise.all([forward(),receive()]).catch(e=>{
      if (!['ECONNRESET','ERR_STREAM_PREMATURE_CLOSE'].includes(e.code)) fault=true;
      front.destroy(); back.destroy();
    });
  });
  try {
    server.listen(0,'127.0.0.1');
    await once(server,'listening');
    const address = server.address();
    assert(address && typeof address !== 'string');
    const result = await invoke(address.port);
    assert(!fault);
    assert.deepEqual(counts,{cursor_rollbacks:Number(mode==='retry'),finished_commits:1,
      lost_commit_replies:Number(mode==='lost'),post_loss_commands:0});
    return {result,counts};
  } finally {
    server.close();
    for (const s of sockets) s.destroy();
    await unlock?.();
  }
}
