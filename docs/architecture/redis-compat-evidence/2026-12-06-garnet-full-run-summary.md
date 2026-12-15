# Server qualification harness run 20261206T122142Z-87e205-atomicity+durability+limits+oom+pubsub_streams+script_isolation+server_semantics+smoke

Docker: 29.9.3 linux/amd64

| Requirement | Server | Profile | Status | Observed |
| --- | --- | --- | --- | --- |
| R1.1 | garnet | aof-wait-tx | INFO | EXEC with runtime WRONGTYPE: GET a=b'1', GET b=b'2'; SET a/SET b applied despite error=True (no rollback) |
| R1.2 | garnet | aof-wait-tx | INFO | queue-time arity error on SET; EXEC -> error(EXECABORT Transaction discarded because of previous errors.); GET a=None; nothing applied=True |
| R1.3 | garnet | aof-wait-tx | PASS | WATCH conflict: EXEC -> None; final value=b'from-b'; A's write absent=True |
| R1.4 | garnet | aof-wait-tx | LIMIT | Lua runtime error after SET: reply=error(ERR Lua encountered an error: WRONGTYPE Operation against a key holding the wrong kind of value.), x persisted=True, y persisted=False; error_reply after SET: reply=error(ERR fenced), x persisted=True (no rollback; scripts must validate before writing) |
| R1.5a | garnet | aof-wait-tx | PASS | success publication reply=[b'ok', 1]; checks={'reply ok,1': True, 'head=1': True, 'event ids 1-1,1-2': True, 'event payloads': True, 'receipt->1': True, 'reachable': True, 'watermark=1': True} (ZSET event log; streams unsupported) |
| R1.5b | garnet | aof-wait-tx | PASS | bad format_version: refused=True zero_writes=True (error(ERR FENCED format_version)); write requirement > client caps: refused=True zero_writes=True (error(ERR FENCED write_requirement)); bad publication_epoch: refused=True zero_writes=True (error(ERR FENCED publication_epoch)); wrong fencing token: refused=True zero_writes=True (error(ERR FENCED fencing_token)); expired lease: refused=True zero_writes=True (error(ERR FENCED lease_expired)); referenced object pending delete: refused=True zero_writes=True (error(ERR FENCED delete_pending)) (ZSET event log; streams unsupported) |
| R1.5c | garnet | aof-wait-tx | PASS | first=[b'ok', 1]; duplicate receipt=[b'duplicate', 1]; zero new writes=True (ZSET event log; streams unsupported) |
| R1.5d | garnet | aof-wait-tx | PASS | 259 binary events (all 0x00..0xff single bytes, full 256-byte sequences, zero-padded); round-trip exact=True; ids 1-1..1-259=True; mismatches=[] (ZSET event log; streams unsupported) |
| R1.6 | garnet | aof-wait-tx | PASS | 2 threads x 300 publications in 1.82s; ok replies=600/600; head=b'600'; receipts=600; event count=1200; worker exceptions=0; non-ok replies=0; checks={'no worker exceptions': True, 'all publications ok': True, 'head==600': True, 'versions dense 1..600': True, 'event count==1200': True, 'event ids unique': True, 'event versions 1..600': True, 'receipts==600': True, 'reachable==600': True} (ZSET event log; streams unsupported) |
| R1.5e-success | garnet | aof-wait-tx | PASS | full publication (2 objects, trash CAS 0->1, 2 ACL sets + 1 ACL del, 3 binary events, subscriber listening) reply=[b'ok', 1, b'notified']; notice=[b'message', b'{r15e-s-6f36a5f4}:notify', b'1']; checks={'subscribed before publish': True, 'reply ok,1,notified': True, 'head=1': True, 'event ids 1-1..1-3': True, 'event payloads exact': True, 'receipt->1': True, 'reachable obj-1,obj-2': True, 'watermark=max(3,2)=3': True, 'trash_authority te-1=1': True, 'trash_receipts trr-1=1': True, 'acl set rules present': True, 'acl rule-old deleted': True, 'notify payload == version': True} (ZSET event log; streams unsupported) |
| R1.5e-fences | garnet | aof-wait-tx | PASS | bad format_version: passed=True zero_writes=True (error(ERR FENCED format_version)); write requirement > client caps: passed=True zero_writes=True (error(ERR FENCED write_requirement)); bad publication_epoch: passed=True zero_writes=True (error(ERR FENCED publication_epoch)); wrong fencing token: passed=True zero_writes=True (error(ERR FENCED fencing_token)); expired lease: passed=True zero_writes=True (error(ERR FENCED lease_expired)); pending-delete object: passed=True zero_writes=True (error(ERR FENCED delete_pending)); settings expiry revision mismatch (stored 5, expected 4): passed=True zero_writes=True (error(ERR FENCED settings-expiry-revision)); trash CAS mismatch (stored 5, expected 4): passed=True zero_writes=True (error(ERR FENCED trash-cas)); trash receipt already consumed: passed=True zero_writes=True (error(ERR FENCED trash-receipt)); duplicate publication receipt: passed=True zero_writes=True ([b'duplicate', 1]) (ZSET event log; streams unsupported) |
| R1.5e-concurrency | garnet | aof-wait-tx | PASS | 4 threads x 200 full publications in 2.96s; ok=800/800; errors=[]; contention 50 rounds x 2 threads, losers=50; checks={'no worker errors': True, 'all 800 publications ok': True, 'head==800': True, 'versions dense 1..800': True, 'event count==2400 (3 events each)': True, 'event ids unique': True, 'receipts==800': True, 'reachable==800': True, 'trash_authority==800': True, 'trash_receipts==800': True, 'acl rules==800': True, 'contention: no racer errors': True, 'contention: 50 rounds per thread': True, 'contention: exactly one winner per round': True, 'contention: every loser FENCED trash-cas': True, 'contention: final revision==50': True, 'contention: trash_receipts==50': True} (ZSET event log; streams unsupported) |
| R1.7a | garnet | aof-wait-tx | PASS | EVAL over 2000 declared KEYS: reply=2000 in 0.369s; last key=b'v' |
| R1.7b | garnet | aof-wait-tx | PASS | 8 MiB ARGV -> SET+STRLEN reply=8388608 in 0.178s; 64 MiB ARGV -> SET+STRLEN reply=67108864 in 0.664s; proto-max-bulk-len=[] |
| R1.7c | garnet | aof-wait-tx | INFO | pre-kill EVALSHA=b'loaded-ok'; after kill9+restart EVALSHA -> error(NOSCRIPT No matching script. Please use EVAL.) (script cache not durable) |
| R1.7d | garnet | aof-wait-tx | UNSUPPORTED | FUNCTION LOAD: error(ERR unknown command 'FUNCTION') |
| R1.7e | garnet | aof-wait-tx | LIMIT | inconclusive: no attempt proved the EVAL was running before PING was judged (start marker/BUSY not observed, or the script finished around PING) in 3 attempts (ZSET event log; streams unsupported) |
| R1.8-mset | garnet | aof-wait-tx | INFO | 64 keys x 500 toggles, bare MSET writer; bare MSET is NOT atomic: 405/809 single-EVAL reads saw a mix of A and B; writer errors=[] (ZSET event log; streams unsupported) |
| R1.8-mset-control | garnet | aof-wait-tx | PASS | 64 keys x 500 toggles, MULTI/MSET/EXEC writer; MULTI/MSET/EXEC control: no torn reads; writer errors=[] (ZSET event log; streams unsupported) |
| R1.5e-crash | garnet | aof-wait-tx | FAIL | trial 1: in-flight=blocked on locked head key (PING responsive) (confirmed=True); EVAL reply readable before kill=False; PARTIAL state after restart, changed keys: {r15e-x0-7b701ac0}:events, {r15e-x0-7b701ac0}:head; trial 2: in-flight=blocked on locked head key (PING responsive) (confirmed=True); EVAL reply readable before kill=False; PARTIAL state after restart, changed keys: {r15e-x1-e218039f}:events, {r15e-x1-e218039f}:head (ZSET event log; streams unsupported) |
| R1.5e-notify-acl-hazard | garnet | aof-wait-tx | INFO | plain PUBLISH as b'pub' -> 0; hazard did not reproduce: PUBLISH inside the script was not denied (reply [b'ok', 1]) (ZSET event log; streams unsupported) |
| R1.5e-notify-acl | garnet | aof-wait-tx | LIMIT | ACL user reply=[b'ok', 1, b'notified']; state complete=True; duplicate retry=[b'duplicate', 1] zero_writes=True; notify did not fail inside the script, so the denial path was not exercised (ZSET event log; streams unsupported) |
| R1.4 | garnet | aof-wait-notx | LIMIT | Lua runtime error after SET: reply=error(ERR Lua encountered an error: WRONGTYPE Operation against a key holding the wrong kind of value.), x persisted=True, y persisted=False; error_reply after SET: reply=error(ERR fenced), x persisted=True (no rollback; scripts must validate before writing) |
| R1.5e-concurrency | garnet | aof-wait-notx | FAIL | 4 threads x 200 full publications in 1.38s; ok=800/800; errors=[]; contention 50 rounds x 2 threads, losers=2; checks={'no worker errors': True, 'all 800 publications ok': True, 'head==800': True, 'versions dense 1..800': True, 'event count==2400 (3 events each)': True, 'event ids unique': True, 'receipts==800': True, 'reachable==800': True, 'trash_authority==800': True, 'trash_receipts==800': True, 'acl rules==800': True, 'contention: no racer errors': True, 'contention: 50 rounds per thread': True, 'contention: exactly one winner per round': False, 'contention: every loser FENCED trash-cas': False, 'contention: final revision==50': True, 'contention: trash_receipts==50': False} (ZSET event log; streams unsupported) |
| R1.6 | garnet | aof-wait-notx | PASS | 2 threads x 300 publications in 1.25s; ok replies=600/600; head=b'600'; receipts=600; event count=1200; worker exceptions=0; non-ok replies=0; checks={'no worker exceptions': True, 'all publications ok': True, 'head==600': True, 'versions dense 1..600': True, 'event count==1200': True, 'event ids unique': True, 'event versions 1..600': True, 'receipts==600': True, 'reachable==600': True} (ZSET event log; streams unsupported) |
| R1.8-mset | garnet | aof-wait-notx | INFO | 64 keys x 500 toggles, bare MSET writer; bare MSET is NOT atomic: 4/634 single-EVAL reads saw a mix of A and B; writer errors=[] (ZSET event log; streams unsupported) |
| R1.8-mset-control | garnet | aof-wait-notx | FAIL | 64 keys x 500 toggles, MULTI/MSET/EXEC writer; MULTI/MSET/EXEC control shows 22 torn reads (control broken); writer errors=[] (ZSET event log; streams unsupported) |
| R1.5e-crash | garnet | aof-wait-notx | FAIL | trial 1: in-flight=dirty read head=1 (uncommitted write visible) (confirmed=True); EVAL reply readable before kill=False; PARTIAL state after restart, changed keys: {r15e-x0-265d03e4}:events, {r15e-x0-265d03e4}:head; trial 2: in-flight=dirty read head=1 (uncommitted write visible) (confirmed=True); EVAL reply readable before kill=False; PARTIAL state after restart, changed keys: {r15e-x1-940cf463}:events, {r15e-x1-940cf463}:head (ZSET event log; streams unsupported) |
| R2.1 | garnet | aof-wait-tx | PASS | lost ACKed batches 0/1000 over 5 SIGKILL-after-last-ACK rounds; per-round lost=[0, 0, 0, 0, 0]; torn rounds=0; rounds with events beyond head=0 |
| R2.2 | garnet | aof-wait-tx | INFO | fsync-family syscalls=0 over 300 ACKed single-batch writes (0.00 per write); io_uring_enter=0; counts={'fsync': 0, 'fdatasync': 0, 'sync_file_range': 0, 'io_uring_enter': 0}; attach=cap-add SYS_PTRACE; data_fds=[/data/AOF/aof.log.0(0140002:O_DIRECT)] |
| R2.1 | garnet | aof-async-tx | FAIL | negative control (no commit wait); lost ACKed batches 1000/1000 over 5 SIGKILL-after-last-ACK rounds; per-round lost=[200, 200, 200, 200, 200]; torn rounds=0; rounds with events beyond head=0 |
| R2.2 | garnet | aof-async-tx | INFO | negative control (no commit wait); fsync-family syscalls=0 over 300 ACKed single-batch writes (0.00 per write); io_uring_enter=0; counts={'fsync': 0, 'fdatasync': 0, 'sync_file_range': 0, 'io_uring_enter': 0}; attach=cap-add SYS_PTRACE; data_fds=[/data/AOF/aof.log.0(0140002:O_DIRECT)] |
| R2.3 | garnet | aof-wait-tx | FAIL | in-flight trials=3/3; trial 1 in flight (visible observed): head=0 keys=10000 PARTIAL/RESTART-FAIL; trial 2 in flight (visible observed): head=0 keys=10000 PARTIAL/RESTART-FAIL; trial 3 in flight (visible observed): head=0 keys=10000 PARTIAL/RESTART-FAIL |
| R2.3 | garnet | aof-wait-notx | FAIL | control (no transaction mode, expect non-atomic state); in-flight trials=3/3; trial 1 in flight (visible observed): head=0 keys=10000 PARTIAL/RESTART-FAIL; trial 2 in flight (visible observed): head=0 keys=10000 PARTIAL/RESTART-FAIL; trial 3 in flight (visible observed): head=0 keys=10000 PARTIAL/RESTART-FAIL |
| R2.4 | garnet | aof-wait-tx | PASS | exactly-once with a complete batch in 10/10; first attempt applied=4, not applied=6 (both branches exercised=True) |
| R8.1 | garnet | aof-wait-tx | UNSUPPORTED | CONFIG GET proto-max-bulk-len -> empty reply (parameter not exposed); bulk/proto-named params: none |
| R8.6 | garnet | aof-wait-tx | UNSUPPORTED | CONFIG GET maxmemory-policy -> empty reply (parameter not exposed); CONFIG GET maxmemory -> empty reply (parameter not exposed); INFO memory has no maxmemory_policy field; adapter cannot verify noeviction through CONFIG GET |
| R8.2 | garnet | aof-wait-tx | PASS | 1 MiB single key: SET 0.04s (max PING 2.2 ms, 3 pings), GET 0.03s (max PING 10.4 ms), sha256 match |
| R8.2 | garnet | aof-wait-tx | PASS | 16 MiB single key: SET 0.17s (max PING 1.9 ms, 11 pings), GET 0.13s (max PING 4.4 ms), sha256 match |
| R8.2 | garnet | aof-wait-tx | PASS | 64 MiB single key: SET 0.51s (max PING 12.2 ms, 32 pings), GET 0.77s (max PING 19.2 ms), sha256 match |
| R8.2 | garnet | aof-wait-tx | PASS | 256 MiB single key: SET 1.78s (max PING 3.8 ms, 115 pings), GET 4.29s (max PING 16.3 ms), sha256 match |
| R8.3 | garnet | aof-wait-tx | PASS | 64 MiB as 64 x 1 MiB keys, pipeline 8: SET 0.47s (max PING 4.0 ms, 31 pings), GET 0.43s (max PING 7.3 ms), reassembly sha256 match |
| R8.3 | garnet | aof-wait-tx | PASS | 256 MiB as 256 x 1 MiB keys, pipeline 8: SET 1.49s (max PING 4.3 ms, 98 pings), GET 2.02s (max PING 23.2 ms), reassembly sha256 match |
| R8.4 | garnet | aof-wait-tier | PASS | [garnet aof-wait-tier mem=700m] 64 MiB single key: SET 64 MiB ok in 0.70s (max PING 4.8 ms) \| container running \| MemUsage 332.3MiB / 700MiB \| verify: 1 values hash-checked (sampled) |
| R8.4 | garnet | aof-wait-tier | FAIL | [garnet aof-wait-tier mem=700m] 256 MiB single key: SET 256 MiB failed after 0.54s: ConnectionClosed: server closed connection \| container running \| MemUsage 338.8MiB / 700MiB \| verify: ConnectionClosed: server closed connection |
| R8.4 | garnet | aof-wait-tier | FAIL | [garnet aof-wait-tier mem=700m] 256 MiB chunked (1 MiB keys): 104/256 x 1 MiB chunks SET in 0.73s before error: ConnectionClosed: server closed connection \| container running \| MemUsage 375.8MiB / 700MiB \| verify: ConnectionClosed: server closed connection |
| R8.4 | garnet | aof-wait-tier | FAIL | [garnet aof-wait-tier mem=700m] ~1.5 GiB dataset (1 MiB keys): 0/1536 x 1 MiB chunks SET in 0.03s before error: ConnectionClosed: server closed connection \| container running \| MemUsage 374MiB / 700MiB \| verify: ConnectionClosed: server closed connection |
| R8.4 | garnet | aof-wait-tier | FAIL | [garnet aof-wait-tier mem=512m] 64 MiB single key: SET 64 MiB failed after 0.42s: ConnectionClosed: server closed connection \| container running \| MemUsage 152.7MiB / 512MiB \| verify: no entries written in this container |
| R8.4 | garnet | aof-wait-tier | FAIL | [garnet aof-wait-tier mem=512m] 256 MiB single key: SET 256 MiB failed after 0.52s: ConnectionClosed: server closed connection \| container running \| MemUsage 159.9MiB / 512MiB \| verify: no entries written in this container |
| R8.4 | garnet | aof-wait-tier | FAIL | [garnet aof-wait-tier mem=512m] 256 MiB chunked (1 MiB keys): 176/256 x 1 MiB chunks SET in 1.63s before error: ConnectionClosed: server closed connection \| container running \| MemUsage 320.4MiB / 512MiB \| verify: ConnectionClosed: server closed connection |
| R8.4 | garnet | aof-wait-tier | FAIL | [garnet aof-wait-tier mem=512m] ~1.5 GiB dataset (1 MiB keys): 0/1536 x 1 MiB chunks SET in 0.03s before error: ConnectionClosed: server closed connection \| container running \| MemUsage 320MiB / 512MiB \| verify: ConnectionClosed: server closed connection |
| R8.5 | garnet | aof-wait-tier | PASS | [garnet aof-wait-tier mem=2g] write 1 GiB (1 MiB keys): 1024 x 1 MiB chunks SET in 7.81s (max PING 4.9 ms) \| container running \| MemUsage 530MiB / 2GiB \| verify: 3 values hash-checked (sampled) |
| R8.5 | garnet | aof-wait-tier | PASS | [garnet aof-wait-tier mem=2g] read back 1 GiB: read back in 12.80s (max PING 30.6 ms): 1024 values hash-checked (full) \| container running \| MemUsage 505.2MiB / 2GiB \| verify: 3 values hash-checked (sampled) |
| R1.9-fcall | garnet | ram-32m | UNSUPPORTED | Garnet 2.2.14 has no FUNCTION LOAD / FCALL; publication covered by eval and shebang only |
| R1.9-ram-fill | garnet | ram-32m | FAIL | silent eviction: all 1024 SETs returned OK, but only 109 keys remain (915 gone, 109 identical); fill:0 readable=False |
| R1.9-ram-over | garnet | ram-32m | INFO | publication over/edge not run: memory was not refused with intact data first |
| R1.9-tier-fill | garnet | tier-32m | PASS | 256 x 256 KiB = 64 MiB written with -m 32m; all keys read back identical, fill:0 readable=True |
| R1.9-tier-spill-eval | garnet | tier-32m | PASS | spill, eval (ZADD publication): applied (1); head=1 events=3/3 receipt=b'1'; expected applied |
| R1.9-tier-spill-shebang | garnet | tier-32m | UNSUPPORTED | spill, shebang (ZADD publication): other-error (Compilation error: [string "?"]:1: unexpected symbol near '#'); head=0 events=0/3 receipt=None; expected applied |
| R7.1 | garnet | aof-wait-tx | PASS | 100/100 messages delivered, order and bytes exact=True; PUBLISH receiver counts=[1] |
| R7.2 | garnet | aof-wait-tx | PASS | SET+PUBLISH in one EVAL: script PUBLISH returned 1; subscriber got the message; SET visible from another conn after receipt=True |
| R7.2 | garnet | aof-wait-tx | INFO | script that raises after SET+PUBLISH: EVAL reply='ERR Lua encountered an error: boom'; message delivered=True; key after error=b'v-err' (writes are not rolled back when value is b'v-err') |
| R7.3 | garnet | aof-wait-tx | INFO | 10 messages published while unsubscribed (receivers=[0]); after resubscribe the first message was the sentinel, so missed messages were not replayed |
| R7.6 | garnet | aof-wait-tx | UNSUPPORTED | CONFIG SET notify-keyspace-events rejected: ERR Unknown option or number of arguments for CONFIG SET - 'notify-keyspace-events' |
| R7.5 | garnet | aof-wait-tx | UNSUPPORTED | CONFIG SET client-output-buffer-limit rejected: ERR Unknown option or number of arguments for CONFIG SET - 'client-output-buffer-limit'; published 63 x 64 KiB in 10.593s (last receiver count=1); subscriber dropped by server=False; subscriber then read 64 of the 64 KiB messages (+3 wait-probe messages) and saw read timeout 5s (socket still open from the client view) |
| R7.4 | garnet | aof-wait-tx | INFO | SIGKILL: subscriber detection ConnectionClosed after 0.000s (server closed connection) |
| R7.4 | garnet | aof-wait-tx | PASS | after SIGKILL+restart: resubscribe on a new connection, receivers=1, message delivered=True |
| R7.4 | garnet | aof-wait-tx | INFO | SIGTERM: exited after 0.54s, ExitCode=143; subscriber detection ConnectionClosed after 0.000s (server closed connection) |
| R7.4 | garnet | aof-wait-tx | PASS | after SIGTERM+restart: resubscribe on a new connection, receivers=1, message delivered=True |
| R7.7a | garnet | aof-wait-tx | UNSUPPORTED | RespError: ERR unknown command 'XADD' |
| R7.7b | garnet | aof-wait-tx | UNSUPPORTED | RespError: ERR unknown command 'XLEN' |
| R7.7c | garnet | aof-wait-tx | UNSUPPORTED | RespError: ERR unknown command 'XLEN' |
| R7.7d | garnet | aof-wait-tx | UNSUPPORTED | RespError: ERR unknown command 'XTRIM' |
| R7.7e | garnet | aof-wait-tx | UNSUPPORTED | RespError: ERR unknown command 'XADD' |
| R7.8 | garnet | aof-wait-tx | PASS | ZRANGEBYSCORE (after,target] matched for 4 ranges; ZREMRANGEBYSCORE -inf (20 removed 59 (expected 59); remaining ZCARD=91 members match=True |
| R7.9 | garnet | aof-wait-tx | UNSUPPORTED | stream SIGKILL durability not tested: ERR unknown command 'XLEN' |
| R7.9 | garnet | aof-wait-tx | PASS | sorted set after SIGKILL+restart: ZCARD 91 -> 91; ZRANGE digest equal=True |
| R3.1-declared | garnet | aof-wait-tx | PASS | 4x500 scripts with declared keys: ok=2000 errors=0 duplicate versions=0 head=2000 ZCARD=4000 receipts=2000 |
| R3.1-undeclared | garnet | aof-wait-tx | FAIL | 4x500 scripts with undeclared keys: ok=2000 errors=0 duplicate versions=0 head=2000 ZCARD=4000 receipts=1998 |
| R3.3 | garnet | aof-wait-tx | PASS | no dirty read; other clients were blocked while the script ran (in-flight probe seen=True, probe timeouts with the reply unread=True) |
| R3.3 | garnet | aof-wait-tx | PASS | no dirty read; other clients were blocked while the script ran (in-flight probe seen=True, probe timeouts with the reply unread=True) |
| R3.2 | garnet | aof-wait-tx | FAIL | 2/2 kills landed mid-script; partial state persisted in 2 (marker present, completion counter absent) |
| R3.1-declared | garnet | aof-wait-notx | PASS | 4x500 scripts with declared keys: ok=2000 errors=0 duplicate versions=0 head=2000 ZCARD=4000 receipts=2000 |
| R3.1-undeclared | garnet | aof-wait-notx | PASS | 4x500 scripts with undeclared keys: ok=2000 errors=0 duplicate versions=0 head=2000 ZCARD=4000 receipts=2000 |
| R3.3 | garnet | aof-wait-notx | FAIL | another client read the script's uncommitted marker while it ran (dirty read) |
| R3.3 | garnet | aof-wait-notx | FAIL | another client read the script's uncommitted marker while it ran (dirty read) |
| R3.2 | garnet | aof-wait-notx | FAIL | 2/2 kills landed mid-script; partial state persisted in 2 (marker present, completion counter absent) |
| R3.4 | garnet | aof-wait-tx | LIMIT | 1500000-command EXEC timed out waiting for visibility (timed out after 120s waiting for EXEC writes visible (last error: TimeoutError('timed out'))); polled 332 times, torn=0 |
| R4.1 | garnet | aof-wait-tx | INFO | bare TIME outside Lua -> ['1796560221', '166171'] |
| R4.1 | garnet | aof-wait-tx | PASS | EVAL with TIME then SET then return succeeded; SET value matches script TIME=True; script TIME minus client clock midpoint -714.5 ms (EVAL round trip 160.4 ms); TIME outside script minus script TIME -128.9 ms |
| R4.2 | garnet | aof-wait-tx | PASS | tokens A=1 B=2 A=3; takeover 47 ms after A's last expiry (32 acquire attempts); stale renew=0, stale publish=0, stale holder after loss renew=0, publish=0; checks failed: none |
| R4.8 | garnet | aof-wait-tx | PASS | shared A/B granted at gen 0; excl refused with shared present; releases -> gen 2; excl granted, shared/excl refused while held; excl granted 435 ms after shared lease expiry (gen 4); checks failed: none |
| R4.3 | garnet | aof-wait-tx | PASS | DBSIZE immediately after 50 persistent SETs = 50; converged to 50 after 1.4 ms |
| R4.3 | garnet | aof-wait-tx | PASS | DBSIZE = 252 before expiry (live 252) and 50 after expiry (live 50); stale-by-expiry keys counted: 0 |
| R4.3 | garnet | aof-wait-tx | PASS | INFO keyspace db0 = keys=50,expires=0,avg_ttl=0 (live expected 50 after expiry; counter matched live count before expiry=True) |
| R4.3 | garnet | aof-wait-tx | PASS | KEYS r43:* returned 0 expired names and 50/50 live persistent keys (value reads not performed) |
| R4.3 | garnet | aof-wait-tx | PASS | SCAN MATCH r43:* returned 0 expired names and 50/50 live persistent keys over full cursor walk |
| R4.3 | garnet | aof-wait-tx | PASS | EXISTS r43:k = 0 after expiry |
| R4.3 | garnet | aof-wait-tx | PASS | TTL r43:k = -2; PTTL r43:k = -2 (expected -2 for both) |
| R4.3 | garnet | aof-wait-tx | PASS | EVAL redis.call('GET') on r43:k returned None |
| R4.3 | garnet | aof-wait-tx | PASS | GET r43:k = None; GET r43:bulk:0 = None |
| R4.4 | garnet | aof-wait-tx | PASS | 10/10 keys absent on server TIME; first-absent minus (accept + 1000 ms): min 0.4, median 2.4, max 13.2 ms; absent before accept + 1000 ms: 0; early-expiry resolution is the poll cadence (median 11.00 ms) |
| R4.5 | garnet | aof-wait-tx | INFO | SELECT 0 -> 'OK' |
| R4.5 | garnet | aof-wait-tx | INFO | SELECT 1 -> 'OK' |
| R4.5 | garnet | aof-wait-tx | INFO | SELECT 15 -> 'OK' |
| R4.5 | garnet | aof-wait-tx | PASS | SELECT 1 accepted; after SET in db1 and SET in db0, db0 GET=b'db0' and db1 GET=b'db1'; isolated=True |
| R4.6 | garnet | aof-wait-tx | INFO | standard ACL SETUSER with &* rejected: ERR Unknown operation '&*'; retrying without &* |
| R4.6 | garnet | aof-wait-tx | INFO | app ACL WHOAMI -> 'app' |
| R4.6 | garnet | aof-wait-tx | LIMIT | CONFIG GET appendfsync denied to app: NOPERM this user has no permissions to run the command |
| R4.6 | garnet | aof-wait-tx | LIMIT | CONFIG GET maxmemory-policy denied to app: NOPERM this user has no permissions to run the command |
| R4.6 | garnet | aof-wait-tx | LIMIT | INFO persistence denied to app: NOPERM this user has no permissions to run the command |
| R4.6 | garnet | aof-wait-tx | LIMIT | INFO memory denied to app: NOPERM this user has no permissions to run the command |
| R4.6 | garnet | aof-wait-tx | INFO | OBJECT ENCODING r46:k for app -> 'raw' |
| R4.6 | garnet | aof-wait-tx | LIMIT | DEBUG denied to app: NOPERM this user has no permissions to run the command |
| R4.6 | garnet | aof-wait-tx | UNSUPPORTED | app SET then WAITAOF 1 0 5000 -> error 'ERR unknown command 'WAITAOF'' |
| R4.6 | garnet | aof-wait-tx | INFO | control: fresh app connection with no write, WAITAOF 1 0 1000 -> error 'ERR unknown command 'WAITAOF'' (not evidence of durability: no write offset to wait for) |
| R4.6 | garnet | aof-wait-tx | INFO | ro ACL WHOAMI -> error 'NOPERM this user has no permissions to run the command' |
| R4.6 | garnet | aof-wait-tx | LIMIT | CONFIG GET appendfsync denied to ro: NOPERM this user has no permissions to run the command |
| R4.6 | garnet | aof-wait-tx | LIMIT | CONFIG GET maxmemory-policy denied to ro: NOPERM this user has no permissions to run the command |
| R4.6 | garnet | aof-wait-tx | LIMIT | INFO persistence denied to ro: NOPERM this user has no permissions to run the command |
| R4.6 | garnet | aof-wait-tx | LIMIT | INFO memory denied to ro: NOPERM this user has no permissions to run the command |
| R4.6 | garnet | aof-wait-tx | INFO | OBJECT ENCODING r46:k for ro -> 'raw' |
| R4.6 | garnet | aof-wait-tx | LIMIT | DEBUG denied to ro: NOPERM this user has no permissions to run the command |
| R4.6 | garnet | aof-wait-tx | UNSUPPORTED | ro SET then WAITAOF 1 0 5000 -> error 'ERR unknown command 'WAITAOF'' |
| R4.6 | garnet | aof-wait-tx | INFO | control: fresh ro connection with no write, WAITAOF 1 0 1000 -> error 'ERR unknown command 'WAITAOF'' (not evidence of durability: no write offset to wait for) |
| R4.7 | garnet | aof-wait-tx | UNSUPPORTED | WAITAOF 1 0 2500 -> error 'ERR unknown command 'WAITAOF'' |
| R4.9-garnet-verify | garnet | aof-wait-tx | INFO | standard ACL SETUSER with &* rejected: ERR Unknown operation '&*'; retrying without &* |
| R4.9-garnet-verify | garnet | - | PASS | aof-commit-wait: durable profile shows aof-commit-wait=yes (expected yes); async profile shows no |
| R4.9-garnet-verify | garnet | - | PASS | aof-commit-freq: durable profile shows aof-commit-freq=0 (expected 0); async profile shows 1000 |
| R4.9-garnet-verify | garnet | - | LIMIT | lua-transaction-mode: wait-tx shows absent, wait-notx shows absent: indistinguishable via CONFIG GET / INFO |
| R4.9-garnet-verify | garnet | - | LIMIT | maxmemory-policy: maxmemory-policy reported as absent (CONFIG GET or INFO memory) |
| R4.9-garnet-verify | garnet | - | LIMIT | restricted-app-config-read: app cannot run CONFIG GET *: NOPERM this user has no permissions to run the command; items 1-2 are not verifiable as app |
| R4.9-garnet-verify | garnet | - | LIMIT | restricted-ro-config-read: ro cannot run CONFIG GET *: NOPERM this user has no permissions to run the command; items 1-2 are not verifiable as ro |
| R4.9-garnet-verify | garnet | - | LIMIT | fail-closed verdict over 6 checks: aof-commit-wait=PASS, aof-commit-freq=PASS, lua-transaction-mode=LIMIT, maxmemory-policy=LIMIT, restricted-app-config-read=LIMIT, restricted-ro-config-read=LIMIT |
| R4.10-garnet-verify | garnet | aof-wait-tx | INFO | standard ACL SETUSER with &* rejected: ERR Unknown operation '&*'; retrying without &* |
| R4.10-garnet-verify | garnet | aof-wait-tx | INFO | COMMITAOF as app -> 'AOF file committed' |
| R4.10-garnet-verify | garnet | aof-wait-tx | LIMIT | COMMITAOF as ro -> error 'NOPERM this user has no permissions to run the command' |
| R4.10-garnet-verify | garnet | aof-wait-tx | INFO | median SET 0.845 ms; SET + COMMITAOF 1.353 ms (200 each); one SET then COMMITAOF -> 'AOF file committed'; CommittedUntilAddress 42508->42612, SafeAofAddress -1->-1, TailAddress 42508->42612 |
| R4.10-garnet-verify | garnet | aof-wait-tx | PASS | SET, COMMITAOF -> 'AOF file committed', then SIGKILL+restart: committed key 'v1'; uncommitted key (no COMMITAOF) 'v2' |
| R4.10-garnet-verify | garnet | aof-async-tx | PASS | SET, COMMITAOF -> 'AOF file committed', then SIGKILL+restart: committed key 'v1'; uncommitted key (no COMMITAOF) None |
| R0 pinned-server-boot | garnet | aof-wait-tx | PASS | version 2.2.14; binary SET/GET round-trip=True |
| R0 pinned-server-boot | garnet | aof-wait-notx | PASS | version 2.2.14; binary SET/GET round-trip=True |
| R0 pinned-server-boot | garnet | aof-async-tx | PASS | version 2.2.14; binary SET/GET round-trip=True |
| R0 pinned-server-boot | garnet | aof-wait-tier | PASS | version 2.2.14; binary SET/GET round-trip=True |
