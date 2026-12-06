# SFS-1166 EloqData Lavik v0.3.2 evidence summary

Base full run: `20261206T130201Z-87e5f4-atomicity+durability+limits+oom+pubsub_streams+script_isolation+server_semantics+smoke` (limits, oom, pubsub_streams, server_semantics, smoke).
Updated `durability` + `script_isolation` + `atomicity` rerun (declared-key durability scripts and direct in-flight observation without Lua PUBLISH beacon): `20261206T131216Z-7309f6-durability+script_isolation+atomicity`.

Docker: 29.9.3 linux/amd64

| Requirement | Server | Profile | Status | Observed |
| --- | --- | --- | --- | --- |
| R1.1 | lavik | direct | INFO | EXEC with runtime WRONGTYPE: GET a=b'1', GET b=b'2'; SET a/SET b applied despite error=True (no rollback) |
| R1.2 | lavik | direct | INFO | queue-time arity error on SET; EXEC -> error(EXECABORT Transaction discarded because of previous errors.); GET a=None; nothing applied=True |
| R1.3 | lavik | direct | PASS | WATCH conflict: EXEC -> None; final value=b'from-b'; A's write absent=True |
| R1.4 | lavik | direct | LIMIT | Lua runtime error after SET: reply=error(WRONGTYPE Operation against a key holding the wrong kind of value), x persisted=True, y persisted=False; error_reply after SET: reply=error(fenced), x persisted=True (no rollback; scripts must validate before writing) |
| R1.5a | lavik | direct | FAIL | success publication reply=error(ERR Script attempted to access an undeclared key); checks={'reply ok,1': False, 'head=1': False, 'event ids 1-1,1-2': False, 'event payloads': False, 'receipt->1': False, 'reachable': False, 'watermark=1': False} (Lua TIME unsupported: now_ms from client clock in ARGV) |
| R1.5b | lavik | direct | FAIL | bad format_version: refused=False zero_writes=True (error(ERR Script attempted to access an undeclared key)); write requirement > client caps: refused=False zero_writes=True (error(ERR Script attempted to access an undeclared key)); bad publication_epoch: refused=False zero_writes=True (error(ERR Script attempted to access an undeclared key)); wrong fencing token: refused=False zero_writes=True (error(ERR Script attempted to access an undeclared key)); expired lease: refused=False zero_writes=True (error(ERR Script attempted to access an undeclared key)); referenced object pending delete: refused=False zero_writes=True (error(ERR Script attempted to access an undeclared key)) (Lua TIME unsupported: now_ms from client clock in ARGV) |
| R1.5c | lavik | direct | FAIL | first=error(ERR Script attempted to access an undeclared key); duplicate receipt=error(ERR Script attempted to access an undeclared key); zero new writes=True (Lua TIME unsupported: now_ms from client clock in ARGV) |
| R1.5d | lavik | direct | FAIL | 259 binary events (all 0x00..0xff single bytes, full 256-byte sequences, zero-padded); round-trip exact=False; ids 1-1..1-259=False; mismatches=[] (Lua TIME unsupported: now_ms from client clock in ARGV) |
| R1.6 | lavik | direct | FAIL | 2 threads x 300 publications in 0.14s; ok replies=0/600; head=b'0'; receipts=0; event count=0; worker exceptions=0; non-ok replies=600; checks={'no worker exceptions': True, 'all publications ok': False, 'head==600': False, 'versions dense 1..600': False, 'event count==1200': False, 'event ids unique': True, 'event versions 1..600': False, 'receipts==600': False, 'reachable==600': False} (Lua TIME unsupported: now_ms from client clock in ARGV) |
| R1.5a-time | lavik | direct | INFO | bare TIME -> error(ERR unknown command 'TIME'); Lua redis.call('TIME') failed: ERR Unknown Redis command called from script: TIME; scripts use the client clock from ARGV |
| R1.5e-success | lavik | direct | FAIL | full publication (2 objects, trash CAS 0->1, 2 ACL sets + 1 ACL del, 3 binary events, subscriber listening) reply=[b'ok', 1, b'notify-failed:ERR command is not allowed from script']; notice=None; checks={'subscribed before publish': True, 'reply ok,1,notified': False, 'head=1': True, 'event ids 1-1..1-3': True, 'event payloads exact': True, 'receipt->1': True, 'reachable obj-1,obj-2': True, 'watermark=max(3,2)=3': True, 'trash_authority te-1=1': True, 'trash_receipts trr-1=1': True, 'acl set rules present': True, 'acl rule-old deleted': True, 'notify payload == version': False} (Lua TIME unsupported: now_ms from client clock in ARGV) |
| R1.5e-fences | lavik | direct | PASS | bad format_version: passed=True zero_writes=True (error(FENCED format_version)); write requirement > client caps: passed=True zero_writes=True (error(FENCED write_requirement)); bad publication_epoch: passed=True zero_writes=True (error(FENCED publication_epoch)); wrong fencing token: passed=True zero_writes=True (error(FENCED fencing_token)); expired lease: passed=True zero_writes=True (error(FENCED lease_expired)); pending-delete object: passed=True zero_writes=True (error(FENCED delete_pending)); settings expiry revision mismatch (stored 5, expected 4): passed=True zero_writes=True (error(FENCED settings-expiry-revision)); trash CAS mismatch (stored 5, expected 4): passed=True zero_writes=True (error(FENCED trash-cas)); trash receipt already consumed: passed=True zero_writes=True (error(FENCED trash-receipt)); duplicate publication receipt: passed=True zero_writes=True ([b'duplicate', 1]) (Lua TIME unsupported: now_ms from client clock in ARGV) |
| R1.5e-concurrency | lavik | direct | PASS | 4 threads x 200 full publications in 58.98s; ok=800/800; errors=[]; contention 50 rounds x 2 threads, losers=50; checks={'no worker errors': True, 'all 800 publications ok': True, 'head==800': True, 'versions dense 1..800': True, 'event count==2400 (3 events each)': True, 'event ids unique': True, 'receipts==800': True, 'reachable==800': True, 'trash_authority==800': True, 'trash_receipts==800': True, 'acl rules==800': True, 'contention: no racer errors': True, 'contention: 50 rounds per thread': True, 'contention: exactly one winner per round': True, 'contention: every loser FENCED trash-cas': True, 'contention: final revision==50': True, 'contention: trash_receipts==50': True} (Lua TIME unsupported: now_ms from client clock in ARGV) |
| R1.7a | lavik | direct | PASS | EVAL over 2000 declared KEYS: reply=2000 in 0.076s; last key=b'v' |
| R1.7b | lavik | direct | PASS | 8 MiB ARGV -> SET+STRLEN reply=8388608 in 0.179s; 64 MiB ARGV -> SET+STRLEN reply=67108864 in 0.773s; proto-max-bulk-len=[] |
| R1.7c | lavik | direct | INFO | pre-kill EVALSHA=b'loaded-ok'; after kill9+restart EVALSHA -> error(NOSCRIPT No matching script. Please use EVAL.) (script cache not durable) |
| R1.7d | lavik | direct | PASS | FUNCTION LOAD ok; pre-kill FCALL=b'fn-ok'; after kill9+restart FCALL=b'fn-ok'; FUNCTION LIST=[[b'library_name', b'sfslib', b'engine', b'LUA', b'functions', [[b'name', b'sfs_fn', b'description', None, b'flags', []]]]] |
| R1.7e | lavik | direct | LIMIT | inconclusive: no attempt proved the EVAL was running before PING was judged (start marker/BUSY not observed, or the script finished around PING) in 3 attempts (Lua TIME unsupported: now_ms from client clock in ARGV) |
| R1.8-mset | lavik | direct | INFO | 64 keys x 500 toggles, bare MSET writer; bare MSET: 0/402 torn reads in this run (not proof of atomicity); writer errors=[] (Lua TIME unsupported: now_ms from client clock in ARGV) |
| R1.8-mset-control | lavik | direct | PASS | 64 keys x 500 toggles, MULTI/MSET/EXEC writer; MULTI/MSET/EXEC control: no torn reads; writer errors=[] (Lua TIME unsupported: now_ms from client clock in ARGV) |
| R1.5e-crash | lavik | direct | PASS | trial 1: in-flight=BUSY reply (BUSY Redis is busy running a script. You can only call SCRIPT KILL or SHUTDOWN N) (confirmed=True); EVAL reply readable before kill=False; no state change after restart; trial 2: in-flight=BUSY reply (BUSY Redis is busy running a script. You can only call SCRIPT KILL or SHUTDOWN N) (confirmed=True); EVAL reply readable before kill=False; no state change after restart (Lua TIME unsupported: now_ms from client clock in ARGV) |
| R1.5e-notify-acl | lavik | - | INFO | not applicable: server does not support Redis ACL channel permissions |
| R2.1 | lavik | direct | PASS | lost ACKed batches 0/1000 over 5 SIGKILL-after-last-ACK rounds; per-round lost=[0, 0, 0, 0, 0]; torn rounds=0; rounds with events beyond head=0 |
| R2.2 | lavik | direct | INFO | fsync-family syscalls=0 over 300 ACKed single-batch writes (0.00 per write); io_uring_enter=120469; counts={'fsync': 0, 'fdatasync': 0, 'sync_file_range': 0, 'io_uring_enter': 120469}; attach=cap-add SYS_PTRACE |
| R2.1 | lavik | direct-default | PASS | control (upstream 100ms flush default, no CRC); lost ACKed batches 0/1000 over 5 SIGKILL-after-last-ACK rounds; per-round lost=[0, 0, 0, 0, 0]; torn rounds=0; rounds with events beyond head=0 |
| R2.2 | lavik | direct-default | INFO | control (upstream 100ms flush default, no CRC); fsync-family syscalls=0 over 300 ACKed single-batch writes (0.00 per write); io_uring_enter=47226; counts={'fsync': 0, 'fdatasync': 0, 'sync_file_range': 0, 'io_uring_enter': 47226}; attach=cap-add SYS_PTRACE |
| R2.3 | lavik | direct | PASS | in-flight trials=3/3; trial 1 in flight (blocked observed): head=0 keys=0 atomic; trial 2 in flight (blocked observed): head=0 keys=0 atomic; trial 3 in flight (blocked observed): head=0 keys=0 atomic |
| R2.4 | lavik | direct | PASS | exactly-once with a complete batch in 10/10; first attempt applied=5, not applied=5 (both branches exercised=True) |
| R8.1 | lavik | direct | UNSUPPORTED | CONFIG GET proto-max-bulk-len -> empty reply (parameter not exposed); bulk/proto-named params: none |
| R8.6 | lavik | direct | INFO | CONFIG GET maxmemory-policy -> empty reply (parameter not exposed); CONFIG GET maxmemory -> empty reply (parameter not exposed); INFO memory maxmemory_policy=noeviction; adapter can read the policy via INFO memory (CONFIG GET does not expose it) |
| R8.2 | lavik | direct | PASS | 1 MiB single key: SET 0.04s (max PING 1.1 ms, 3 pings), GET 0.01s (max PING 1.0 ms), sha256 match |
| R8.2 | lavik | direct | PASS | 16 MiB single key: SET 0.13s (max PING 3.8 ms, 9 pings), GET 0.21s (max PING 16.2 ms), sha256 match |
| R8.2 | lavik | direct | PASS | 64 MiB single key: SET 0.44s (max PING 8.2 ms, 28 pings), GET 1.08s (max PING 27.5 ms), sha256 match |
| R8.2 | lavik | direct | PASS | 256 MiB single key: SET 2.20s (max PING 7.3 ms, 141 pings), GET 5.39s (max PING 204.4 ms), sha256 match |
| R8.3 | lavik | direct | PASS | 64 MiB as 64 x 1 MiB keys, pipeline 8: SET 0.47s (max PING 17.6 ms, 29 pings), GET 0.59s (max PING 12.8 ms), reassembly sha256 match |
| R8.3 | lavik | direct | PASS | 256 MiB as 256 x 1 MiB keys, pipeline 8: SET 1.54s (max PING 3.8 ms, 101 pings), GET 2.17s (max PING 12.4 ms), reassembly sha256 match |
| R8.4 | lavik | direct-lowram | LIMIT | [lavik direct-lowram mem=700m] 64 MiB single key: SET 64 MiB failed after 0.11s: RespError: ERR client request buffers exceed the memory limit \| container running \| MemUsage 237MiB / 700MiB \| verify: no entries written in this container |
| R8.4 | lavik | direct-lowram | LIMIT | [lavik direct-lowram mem=700m] 256 MiB single key: SET 256 MiB failed after 0.23s: RespError: ERR client request buffers exceed the memory limit \| container running \| MemUsage 238.1MiB / 700MiB \| verify: no entries written in this container |
| R8.4 | lavik | direct-lowram | PASS | [lavik direct-lowram mem=700m] 256 MiB chunked (1 MiB keys): 256 x 1 MiB chunks SET in 1.57s (max PING 3.7 ms) \| container running \| MemUsage 282.9MiB / 700MiB \| verify: 3 values hash-checked (sampled) |
| R8.4 | lavik | direct-lowram | PASS | [lavik direct-lowram mem=700m] ~1.5 GiB dataset (1 MiB keys): 1536 x 1 MiB chunks SET in 8.47s (max PING 4.8 ms) \| container running \| MemUsage 322.2MiB / 700MiB \| verify: 6 values hash-checked (sampled) |
| R8.4 | lavik | direct-lowram | LIMIT | [lavik direct-lowram mem=512m] 64 MiB single key: SET 64 MiB failed after 0.10s: RespError: ERR client request buffers exceed the memory limit \| container running \| MemUsage 237.8MiB / 512MiB \| verify: no entries written in this container |
| R8.4 | lavik | direct-lowram | LIMIT | [lavik direct-lowram mem=512m] 256 MiB single key: SET 256 MiB failed after 0.23s: RespError: ERR client request buffers exceed the memory limit \| container running \| MemUsage 237.9MiB / 512MiB \| verify: no entries written in this container |
| R8.4 | lavik | direct-lowram | PASS | [lavik direct-lowram mem=512m] 256 MiB chunked (1 MiB keys): 256 x 1 MiB chunks SET in 1.58s (max PING 13.1 ms) \| container running \| MemUsage 282.7MiB / 512MiB \| verify: 3 values hash-checked (sampled) |
| R8.4 | lavik | direct-lowram | PASS | [lavik direct-lowram mem=512m] ~1.5 GiB dataset (1 MiB keys): 1536 x 1 MiB chunks SET in 8.41s (max PING 3.8 ms) \| container running \| MemUsage 323MiB / 512MiB \| verify: 6 values hash-checked (sampled) |
| R8.5 | lavik | direct-2g | PASS | [lavik direct-2g mem=2g] write 1 GiB (1 MiB keys): 1024 x 1 MiB chunks SET in 5.75s (max PING 6.1 ms) \| container running \| MemUsage 303.1MiB / 2GiB \| verify: 3 values hash-checked (sampled) |
| R8.5 | lavik | direct-2g | PASS | [lavik direct-2g mem=2g] read back 1 GiB: read back in 16.53s (max PING 26.0 ms): 1024 values hash-checked (full) \| container running \| MemUsage 302.9MiB / 2GiB \| verify: 3 values hash-checked (sampled) |
| R1.9-lavik-fill | lavik | oom-280m | PASS | OOM refusal at key 0 (OOM command not allowed when used memory > 'maxmemory'.); all 0 earlier keys read back identical, fill:0 readable=False; maxmemory_policy:noeviction; idle used_memory 226780688 |
| R1.9-lavik-over-eval | lavik | oom-280m | PASS | over, eval (ZADD publication): refused (OOM logical database indexes); head=0 events=0/3 receipt=None; expected refused |
| R1.9-lavik-over-shebang | lavik | oom-280m | FAIL | over, shebang (ZADD publication): other-error (ERR Error compiling script: user_script:1: unexpected symbol near '#'); head=0 events=0/3 receipt=None; expected refused |
| R1.9-lavik-over-fcall | lavik | oom-280m | PASS | over, fcall (ZADD publication): refused (OOM logical database indexes); head=0 events=0/3 receipt=None; expected refused |
| R1.9-lavik-edge | lavik | oom-280m | INFO | edge state not reached: deleting all 0 fill keys did not free room for a 1 KiB write |
| R7.1 | lavik | direct | PASS | 100/100 messages delivered, order and bytes exact=True; PUBLISH receiver counts=[1] |
| R7.2 | lavik | direct | UNSUPPORTED | EVAL with PUBLISH rejected: ERR command is not allowed from script |
| R7.3 | lavik | direct | INFO | 10 messages published while unsubscribed (receivers=[0]); after resubscribe the first message was the sentinel, so missed messages were not replayed |
| R7.6 | lavik | direct | UNSUPPORTED | CONFIG SET notify-keyspace-events rejected: ERR Unsupported CONFIG parameter: notify-keyspace-events |
| R7.5 | lavik | direct | UNSUPPORTED | CONFIG SET client-output-buffer-limit rejected: ERR Unsupported CONFIG parameter: client-output-buffer-limit; published 320 x 64 KiB in 0.59s (last receiver count=1); subscriber dropped by server=False; subscriber then read 320 of the 64 KiB messages (+525 wait-probe messages) and saw read timeout 5s (socket still open from the client view) |
| R7.4 | lavik | direct | INFO | SIGKILL: subscriber detection ConnectionClosed after 0.000s (server closed connection) |
| R7.4 | lavik | direct | PASS | after SIGKILL+restart: resubscribe on a new connection, receivers=1, message delivered=True |
| R7.4 | lavik | direct | INFO | SIGTERM: exited after 0.53s, ExitCode=0; subscriber detection ConnectionClosed after 0.000s (server closed connection) |
| R7.4 | lavik | direct | PASS | after SIGTERM+restart: resubscribe on a new connection, receivers=1, message delivered=True |
| R7.7a | lavik | direct | PASS | XRANGE '<v+1>-0'..'<t>-18446744073709551615' matched expected id lists for 6 (after,target] pairs; an end of '20-0' returns 60 of 60 entries (splits batch 20) |
| R7.7b | lavik | direct | PASS | XADD with ids <= last id 50-0 rejected for 3 attempts; XLEN unchanged=True; replies=[('50-0', 'ERR The ID specified in XADD is equal or smaller than the target stream top item'), ('49-0', 'ERR The ID specified in XADD is equal or smaller than the target stream top item'), ('1-0', 'ERR The ID specified in XADD is equal or smaller than the target stream top item')] |
| R7.7c | lavik | direct | PASS | XLEN=150, full XRANGE=150, expected=150 |
| R7.7d | lavik | direct | PASS | XTRIM MINID 20-0 removed 59 (expected 59); repeat removed 0; remaining ids equal versions 20..50 exactly=True (remaining 91) |
| R7.7e | lavik | direct | FAIL | XREAD BLOCK 2000 from 50-0: reply None 1.4 ms after XADD; reader observed blocked (cmd=xread, no reply yet) before XADD=False |
| R7.8 | lavik | direct | PASS | ZRANGEBYSCORE (after,target] matched for 4 ranges; ZREMRANGEBYSCORE -inf (20 removed 59 (expected 59); remaining ZCARD=91 members match=True |
| R7.9 | lavik | direct | PASS | stream after SIGKILL+restart: XLEN 92 -> 92; XRANGE digest equal=True |
| R7.9 | lavik | direct | PASS | sorted set after SIGKILL+restart: ZCARD 91 -> 91; ZRANGE digest equal=True |
| R3.1-declared | lavik | direct | PASS | 4x500 scripts with declared keys: ok=2000 errors=0 duplicate versions=0 head=2000 XLEN=4000 receipts=2000 |
| R3.1-undeclared | lavik | direct | FAIL | 4x500 scripts with undeclared keys: ok=0 errors=2000 duplicate versions=0 head=0 XLEN=0 receipts=0; first error: ERR Script attempted to access an undeclared key |
| R3.3 | lavik | direct | PASS | no dirty read; other clients were blocked while the script ran (in-flight probe seen=True, probe timeouts with the reply unread=True) |
| R3.3 | lavik | direct | PASS | no dirty read; other clients were blocked while the script ran (in-flight probe seen=True, probe timeouts with the reply unread=True) |
| R3.2 | lavik | direct | PASS | 2/2 kills landed mid-script; no partial state survived restart |
| R3.4 | lavik | direct | LIMIT | 1500000-command EXEC timed out waiting for visibility (timed out after 120s waiting for EXEC writes visible (last error: TimeoutError('timed out'))); polled 0 times, torn=0 |
| R4.1 | lavik | direct | UNSUPPORTED | bare TIME outside Lua -> error 'ERR unknown command 'TIME'' |
| R4.1 | lavik | direct | FAIL | EVAL with redis.call('TIME') -> error 'ERR Unknown Redis command called from script: TIME' |
| R4.2 | lavik | direct | FAIL | aborted: RespError: ERR Unknown Redis command called from script: TIME |
| R4.8 | lavik | direct | FAIL | aborted: RespError: ERR Unknown Redis command called from script: TIME |
| R4.3 | lavik | direct | PASS | DBSIZE immediately after 50 persistent SETs = 50; converged to 50 after 0.8 ms |
| R4.3 | lavik | direct | LIMIT | DBSIZE = 252 before expiry (live 252) and 250 after expiry (live 50); stale-by-expiry keys counted: 200 |
| R4.3 | lavik | direct | LIMIT | INFO keyspace db0 = keys=250 (live expected 50 after expiry; counter matched live count before expiry=True) |
| R4.3 | lavik | direct | PASS | KEYS r43:* returned 0 expired names and 50/50 live persistent keys (value reads not performed) |
| R4.3 | lavik | direct | PASS | SCAN MATCH r43:* returned 0 expired names and 50/50 live persistent keys over full cursor walk |
| R4.3 | lavik | direct | PASS | EXISTS r43:k = 0 after expiry |
| R4.3 | lavik | direct | PASS | TTL r43:k = -2; PTTL r43:k = -2 (expected -2 for both) |
| R4.3 | lavik | direct | PASS | EVAL redis.call('GET') on r43:k returned None |
| R4.3 | lavik | direct | PASS | GET r43:k = None; GET r43:bulk:0 = None |
| R4.4 | lavik | direct | FAIL | aborted: RespError: ERR Unknown Redis command called from script: TIME |
| R4.5 | lavik | direct | INFO | SELECT 0 -> 'OK' |
| R4.5 | lavik | direct | INFO | SELECT 1 -> 'OK' |
| R4.5 | lavik | direct | INFO | SELECT 15 -> 'OK' |
| R4.5 | lavik | direct | PASS | SELECT 1 accepted; after SET in db1 and SET in db0, db0 GET=b'db0' and db1 GET=b'db1'; isolated=True |
| R4.6 | lavik | direct | UNSUPPORTED | ACL LIST -> error 'ERR unknown command 'ACL'' |
| R4.7 | lavik | direct | UNSUPPORTED | WAITAOF 1 0 2500 -> error 'ERR unknown command 'WAITAOF'' |
| R4.9-lavik-verify | lavik | - | LIMIT | CRC/flush settings visible at connect time: direct=none; direct-default=none; distinguishable=False |
| R4.9-lavik-verify | lavik | - | PASS | eviction policy visible: {'memory.maxmemory': '40171382375', 'memory.maxmemory_human': '37.41G', 'memory.maxmemory_clients': '2008569118', 'memory.maxmemory_policy': 'noeviction'} |
| R0 pinned-server-boot | lavik | direct | PASS | version 0.3.2; binary SET/GET round-trip=True |
| R0 pinned-server-boot | lavik | direct-default | PASS | version 0.3.2; binary SET/GET round-trip=True |
| R0 pinned-server-boot | lavik | direct-lowram | PASS | version 0.3.2; binary SET/GET round-trip=True |
| R0 pinned-server-boot | lavik | direct-2g | PASS | version 0.3.2; binary SET/GET round-trip=True |
