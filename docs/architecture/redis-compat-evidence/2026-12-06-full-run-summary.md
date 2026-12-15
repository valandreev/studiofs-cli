# Server qualification harness run 20261206T013205Z-06857d-atomicity+durability+limits+oom+pubsub_streams+script_isolation+server_semantics+smoke

Docker: 29.8.2 linux/arm64

| Requirement | Server | Profile | Status | Observed |
| --- | --- | --- | --- | --- |
| R1.1 | kvrocks | sync | INFO | EXEC with runtime WRONGTYPE: GET a=b'1', GET b=b'2'; SET a/SET b applied despite error=True (no rollback) |
| R1.2 | kvrocks | sync | INFO | queue-time arity error on SET; EXEC -> error(EXECABORT Transaction discarded); GET a=None; nothing applied=True |
| R1.3 | kvrocks | sync | PASS | WATCH conflict: EXEC -> None; final value=b'from-b'; A's write absent=True |
| R1.4 | kvrocks | sync | LIMIT | Lua runtime error after SET: reply=error(ERR running script (call to f_d8743b48b5b007d57422e33db8277beaf1cdb974): @user_script:1: Invalid argument: WRONGTYPE Operation against a key holding the wrong kind of value), x persisted=True, y persisted=False; error_reply after SET: reply=error(fenced), x persisted=True (no rollback; scripts must validate before writing) |
| R1.5a | kvrocks | sync | PASS | success publication reply=[b'ok', 1]; checks={'reply ok,1': True, 'head=1': True, 'stream ids': True, 'stream payloads': True, 'receipt->1': True, 'reachable': True, 'watermark=1': True} |
| R1.5b | kvrocks | sync | PASS | bad format_version: refused=True zero_writes=True (error(FENCED format_version)); write requirement > client caps: refused=True zero_writes=True (error(FENCED write_requirement)); bad publication_epoch: refused=True zero_writes=True (error(FENCED publication_epoch)); wrong fencing token: refused=True zero_writes=True (error(FENCED fencing_token)); expired lease: refused=True zero_writes=True (error(FENCED lease_expired)); referenced object pending delete: refused=True zero_writes=True (error(FENCED delete_pending)) |
| R1.5c | kvrocks | sync | PASS | first=[b'ok', 1]; duplicate receipt=[b'duplicate', 1]; zero new writes=True |
| R1.5d | kvrocks | sync | PASS | 259 binary events (all 0x00..0xff single bytes, full 256-byte sequences, zero-padded); round-trip exact=True; ids 1-1..1-259=True; mismatches=[] |
| R1.6 | kvrocks | sync | FAIL | 2 threads x 300 publications in 3.07s; ok replies=565/600; head=b'558'; receipts=546; XLEN=1082; worker exceptions=0; non-ok replies=35; checks={'no worker exceptions': True, 'all publications ok': False, 'head==600': False, 'versions dense 1..600': False, 'stream XLEN==1200': False, 'stream ids unique': True, 'stream version set 1..600': False, 'receipts==600': False, 'reachable==600': False} |
| R1.5e-success | kvrocks | sync | PASS | full publication (2 objects, trash CAS 0->1, 2 ACL sets + 1 ACL del, 3 binary events, subscriber listening) reply=[b'ok', 1, b'notified']; notice=[b'message', b'{r15e-s-e2fbfc1c}:notify', b'1']; checks={'subscribed before publish': True, 'reply ok,1,notified': True, 'head=1': True, 'stream ids 1-1..1-3': True, 'stream payloads exact': True, 'receipt->1': True, 'reachable obj-1,obj-2': True, 'watermark=max(3,2)=3': True, 'trash_authority te-1=1': True, 'trash_receipts trr-1=1': True, 'acl set rules present': True, 'acl rule-old deleted': True, 'notify payload == version': True} |
| R1.5e-fences | kvrocks | sync | PASS | bad format_version: passed=True zero_writes=True (error(FENCED format_version)); write requirement > client caps: passed=True zero_writes=True (error(FENCED write_requirement)); bad publication_epoch: passed=True zero_writes=True (error(FENCED publication_epoch)); wrong fencing token: passed=True zero_writes=True (error(FENCED fencing_token)); expired lease: passed=True zero_writes=True (error(FENCED lease_expired)); pending-delete object: passed=True zero_writes=True (error(FENCED delete_pending)); settings expiry revision mismatch (stored 5, expected 4): passed=True zero_writes=True (error(FENCED settings-expiry-revision)); trash CAS mismatch (stored 5, expected 4): passed=True zero_writes=True (error(FENCED trash-cas)); trash receipt already consumed: passed=True zero_writes=True (error(FENCED trash-receipt)); duplicate publication receipt: passed=True zero_writes=True ([b'duplicate', 1]) |
| R1.5e-concurrency | kvrocks | sync | PASS | 4 threads x 200 full publications in 6.38s; ok=800/800; errors=[]; contention 50 rounds x 2 threads, losers=50; checks={'no worker errors': True, 'all 800 publications ok': True, 'head==800': True, 'versions dense 1..800': True, 'XLEN==2400 (3 events each)': True, 'stream ids unique': True, 'receipts==800': True, 'reachable==800': True, 'trash_authority==800': True, 'trash_receipts==800': True, 'acl rules==800': True, 'contention: no racer errors': True, 'contention: 50 rounds per thread': True, 'contention: exactly one winner per round': True, 'contention: every loser FENCED trash-cas': True, 'contention: final revision==50': True, 'contention: trash_receipts==50': True} |
| R1.7a | kvrocks | sync | PASS | EVAL over 2000 declared KEYS: reply=2000 in 0.889s; last key=b'v' |
| R1.7b | kvrocks | sync | PASS | 8 MiB ARGV -> SET+STRLEN reply=8388608 in 0.028s; 64 MiB ARGV -> SET+STRLEN reply=67108864 in 0.229s; proto-max-bulk-len=[b'proto-max-bulk-len', b'536870912'] |
| R1.7c | kvrocks | sync | INFO | pre-kill EVALSHA=b'loaded-ok'; after kill9+restart EVALSHA still returns loaded-ok (script cache survived) |
| R1.7d | kvrocks | sync | PASS | FUNCTION LOAD ok; pre-kill FCALL=b'fn-ok'; after kill9+restart FCALL=b'fn-ok'; FUNCTION LIST=[[b'library_name', b'sfslib']] |
| R1.7e | kvrocks | sync | INFO | second client PING answered 'PONG' after 0.0s while EVAL was still running (no BUSY); SCRIPT KILL -> error(ERR Unknown SCRIPT subcommand or wrong number of arguments); EVAL -> 19405300 |
| R1.5e-crash | kvrocks | sync | FAIL | trial 1: in-flight=dirty read head=1 (uncommitted write visible) (confirmed=True); EVAL reply readable before kill=False; PARTIAL state after restart, changed keys: {r15e-x0-ac877399}:events, {r15e-x0-ac877399}:head; trial 2: in-flight=dirty read head=1 (uncommitted write visible) (confirmed=True); EVAL reply readable before kill=False; PARTIAL state after restart, changed keys: {r15e-x1-67eca209}:events, {r15e-x1-67eca209}:head |
| R1.5e-notify-acl | kvrocks | - | INFO | not applicable: no ACL channel permissions tested on Kvrocks |
| R1.1 | redis | aof-always | INFO | EXEC with runtime WRONGTYPE: GET a=b'1', GET b=b'2'; SET a/SET b applied despite error=True (no rollback) |
| R1.2 | redis | aof-always | INFO | queue-time arity error on SET; EXEC -> error(EXECABORT Transaction discarded because of previous errors.); GET a=None; nothing applied=True |
| R1.3 | redis | aof-always | PASS | WATCH conflict: EXEC -> None; final value=b'from-b'; A's write absent=True |
| R1.4 | redis | aof-always | LIMIT | Lua runtime error after SET: reply=error(WRONGTYPE Operation against a key holding the wrong kind of value script: d8743b48b5b007d57422e33db8277beaf1cdb974, on @user_script:1.), x persisted=True, y persisted=False; error_reply after SET: reply=error(ERR fenced), x persisted=True (no rollback; scripts must validate before writing) |
| R1.5a | redis | aof-always | PASS | success publication reply=[b'ok', 1]; checks={'reply ok,1': True, 'head=1': True, 'stream ids': True, 'stream payloads': True, 'receipt->1': True, 'reachable': True, 'watermark=1': True} |
| R1.5b | redis | aof-always | PASS | bad format_version: refused=True zero_writes=True (error(FENCED format_version)); write requirement > client caps: refused=True zero_writes=True (error(FENCED write_requirement)); bad publication_epoch: refused=True zero_writes=True (error(FENCED publication_epoch)); wrong fencing token: refused=True zero_writes=True (error(FENCED fencing_token)); expired lease: refused=True zero_writes=True (error(FENCED lease_expired)); referenced object pending delete: refused=True zero_writes=True (error(FENCED delete_pending)) |
| R1.5c | redis | aof-always | PASS | first=[b'ok', 1]; duplicate receipt=[b'duplicate', 1]; zero new writes=True |
| R1.5d | redis | aof-always | PASS | 259 binary events (all 0x00..0xff single bytes, full 256-byte sequences, zero-padded); round-trip exact=True; ids 1-1..1-259=True; mismatches=[] |
| R1.6 | redis | aof-always | PASS | 2 threads x 300 publications in 0.33s; ok replies=600/600; head=b'600'; receipts=600; XLEN=1200; worker exceptions=0; non-ok replies=0; checks={'no worker exceptions': True, 'all publications ok': True, 'head==600': True, 'versions dense 1..600': True, 'stream XLEN==1200': True, 'stream ids unique': True, 'stream version set 1..600': True, 'receipts==600': True, 'reachable==600': True} |
| R1.5e-success | redis | aof-always | PASS | full publication (2 objects, trash CAS 0->1, 2 ACL sets + 1 ACL del, 3 binary events, subscriber listening) reply=[b'ok', 1, b'notified']; notice=[b'message', b'{r15e-s-47479fe1}:notify', b'1']; checks={'subscribed before publish': True, 'reply ok,1,notified': True, 'head=1': True, 'stream ids 1-1..1-3': True, 'stream payloads exact': True, 'receipt->1': True, 'reachable obj-1,obj-2': True, 'watermark=max(3,2)=3': True, 'trash_authority te-1=1': True, 'trash_receipts trr-1=1': True, 'acl set rules present': True, 'acl rule-old deleted': True, 'notify payload == version': True} |
| R1.5e-fences | redis | aof-always | PASS | bad format_version: passed=True zero_writes=True (error(FENCED format_version)); write requirement > client caps: passed=True zero_writes=True (error(FENCED write_requirement)); bad publication_epoch: passed=True zero_writes=True (error(FENCED publication_epoch)); wrong fencing token: passed=True zero_writes=True (error(FENCED fencing_token)); expired lease: passed=True zero_writes=True (error(FENCED lease_expired)); pending-delete object: passed=True zero_writes=True (error(FENCED delete_pending)); settings expiry revision mismatch (stored 5, expected 4): passed=True zero_writes=True (error(FENCED settings-expiry-revision)); trash CAS mismatch (stored 5, expected 4): passed=True zero_writes=True (error(FENCED trash-cas)); trash receipt already consumed: passed=True zero_writes=True (error(FENCED trash-receipt)); duplicate publication receipt: passed=True zero_writes=True ([b'duplicate', 1]) |
| R1.5e-concurrency | redis | aof-always | PASS | 4 threads x 200 full publications in 0.17s; ok=800/800; errors=[]; contention 50 rounds x 2 threads, losers=50; checks={'no worker errors': True, 'all 800 publications ok': True, 'head==800': True, 'versions dense 1..800': True, 'XLEN==2400 (3 events each)': True, 'stream ids unique': True, 'receipts==800': True, 'reachable==800': True, 'trash_authority==800': True, 'trash_receipts==800': True, 'acl rules==800': True, 'contention: no racer errors': True, 'contention: 50 rounds per thread': True, 'contention: exactly one winner per round': True, 'contention: every loser FENCED trash-cas': True, 'contention: final revision==50': True, 'contention: trash_receipts==50': True} |
| R1.7a | redis | aof-always | PASS | EVAL over 2000 declared KEYS: reply=2000 in 0.003s; last key=b'v' |
| R1.7b | redis | aof-always | PASS | 8 MiB ARGV -> SET+STRLEN reply=8388608 in 0.019s; 64 MiB ARGV -> SET+STRLEN reply=67108864 in 0.14s; proto-max-bulk-len=[b'proto-max-bulk-len', b'536870912'] |
| R1.7c | redis | aof-always | INFO | pre-kill EVALSHA=b'loaded-ok'; after kill9+restart EVALSHA -> error(NOSCRIPT No matching script. Please use EVAL.) (script cache not durable) |
| R1.7d | redis | aof-always | PASS | FUNCTION LOAD ok; pre-kill FCALL=b'fn-ok'; after kill9+restart FCALL=b'fn-ok'; FUNCTION LIST=[[b'library_name', b'sfslib', b'engine', b'LUA', b'functions', [[b'name', b'sfs_fn', b'description', None, b'flags', []]]]] |
| R1.7e | redis | aof-always | INFO | second client PING during the 8s EVAL (writes a start marker first) got error(BUSY Redis is busy running a script. You can only call SCRIPT KILL or SHUTDOWN NOSAVE.) after 0.001s; SCRIPT KILL -> error(UNKILLABLE Sorry the script already executed write commands against the dataset. You can either wait the script termination or kill the server in a hard way using the SHUTDOWN NOSAVE command.); EVAL -> 23159999 |
| R1.5e-crash | redis | aof-always | PASS | trial 1: in-flight=BUSY reply (BUSY Redis is busy running a script. You can only call SCRIPT KILL or SHUTDOWN N) (confirmed=True); EVAL reply readable before kill=False; no state change after restart; trial 2: in-flight=BUSY reply (BUSY Redis is busy running a script. You can only call SCRIPT KILL or SHUTDOWN N) (confirmed=True); EVAL reply readable before kill=False; no state change after restart |
| R1.5e-notify-acl-hazard | redis | aof-always | INFO | plain PUBLISH as b'pub' -> error(NOPERM No permissions to access a channel); HAZARD reproduced: hazard script replied error(ERR ACL failure in script: No permissions to access a channel script: 9c3485c2deff710fe21223a73aafcf3d27bd1fc8, on @user_script:82.) after writes; head/events/receipts/reachable persisted (no rollback) |
| R1.5e-notify-acl | redis | aof-always | PASS | ACL user reply=[b'ok', 1, b'notify-failed:ERR ACL failure in script: No permissions to access a channel']; state complete=True; duplicate retry=[b'duplicate', 1] zero_writes=True |
| R1.1 | valkey | aof-always | INFO | EXEC with runtime WRONGTYPE: GET a=b'1', GET b=b'2'; SET a/SET b applied despite error=True (no rollback) |
| R1.2 | valkey | aof-always | INFO | queue-time arity error on SET; EXEC -> error(EXECABORT Transaction discarded because of previous errors.); GET a=None; nothing applied=True |
| R1.3 | valkey | aof-always | PASS | WATCH conflict: EXEC -> None; final value=b'from-b'; A's write absent=True |
| R1.4 | valkey | aof-always | LIMIT | Lua runtime error after SET: reply=error(WRONGTYPE Operation against a key holding the wrong kind of value script: d8743b48b5b007d57422e33db8277beaf1cdb974, on @user_script:1.), x persisted=True, y persisted=False; error_reply after SET: reply=error(ERR fenced), x persisted=True (no rollback; scripts must validate before writing) |
| R1.5a | valkey | aof-always | PASS | success publication reply=[b'ok', 1]; checks={'reply ok,1': True, 'head=1': True, 'stream ids': True, 'stream payloads': True, 'receipt->1': True, 'reachable': True, 'watermark=1': True} |
| R1.5b | valkey | aof-always | PASS | bad format_version: refused=True zero_writes=True (error(FENCED format_version)); write requirement > client caps: refused=True zero_writes=True (error(FENCED write_requirement)); bad publication_epoch: refused=True zero_writes=True (error(FENCED publication_epoch)); wrong fencing token: refused=True zero_writes=True (error(FENCED fencing_token)); expired lease: refused=True zero_writes=True (error(FENCED lease_expired)); referenced object pending delete: refused=True zero_writes=True (error(FENCED delete_pending)) |
| R1.5c | valkey | aof-always | PASS | first=[b'ok', 1]; duplicate receipt=[b'duplicate', 1]; zero new writes=True |
| R1.5d | valkey | aof-always | PASS | 259 binary events (all 0x00..0xff single bytes, full 256-byte sequences, zero-padded); round-trip exact=True; ids 1-1..1-259=True; mismatches=[] |
| R1.6 | valkey | aof-always | PASS | 2 threads x 300 publications in 0.26s; ok replies=600/600; head=b'600'; receipts=600; XLEN=1200; worker exceptions=0; non-ok replies=0; checks={'no worker exceptions': True, 'all publications ok': True, 'head==600': True, 'versions dense 1..600': True, 'stream XLEN==1200': True, 'stream ids unique': True, 'stream version set 1..600': True, 'receipts==600': True, 'reachable==600': True} |
| R1.5e-success | valkey | aof-always | PASS | full publication (2 objects, trash CAS 0->1, 2 ACL sets + 1 ACL del, 3 binary events, subscriber listening) reply=[b'ok', 1, b'notified']; notice=[b'message', b'{r15e-s-47de0f6a}:notify', b'1']; checks={'subscribed before publish': True, 'reply ok,1,notified': True, 'head=1': True, 'stream ids 1-1..1-3': True, 'stream payloads exact': True, 'receipt->1': True, 'reachable obj-1,obj-2': True, 'watermark=max(3,2)=3': True, 'trash_authority te-1=1': True, 'trash_receipts trr-1=1': True, 'acl set rules present': True, 'acl rule-old deleted': True, 'notify payload == version': True} |
| R1.5e-fences | valkey | aof-always | PASS | bad format_version: passed=True zero_writes=True (error(FENCED format_version)); write requirement > client caps: passed=True zero_writes=True (error(FENCED write_requirement)); bad publication_epoch: passed=True zero_writes=True (error(FENCED publication_epoch)); wrong fencing token: passed=True zero_writes=True (error(FENCED fencing_token)); expired lease: passed=True zero_writes=True (error(FENCED lease_expired)); pending-delete object: passed=True zero_writes=True (error(FENCED delete_pending)); settings expiry revision mismatch (stored 5, expected 4): passed=True zero_writes=True (error(FENCED settings-expiry-revision)); trash CAS mismatch (stored 5, expected 4): passed=True zero_writes=True (error(FENCED trash-cas)); trash receipt already consumed: passed=True zero_writes=True (error(FENCED trash-receipt)); duplicate publication receipt: passed=True zero_writes=True ([b'duplicate', 1]) |
| R1.5e-concurrency | valkey | aof-always | PASS | 4 threads x 200 full publications in 0.29s; ok=800/800; errors=[]; contention 50 rounds x 2 threads, losers=50; checks={'no worker errors': True, 'all 800 publications ok': True, 'head==800': True, 'versions dense 1..800': True, 'XLEN==2400 (3 events each)': True, 'stream ids unique': True, 'receipts==800': True, 'reachable==800': True, 'trash_authority==800': True, 'trash_receipts==800': True, 'acl rules==800': True, 'contention: no racer errors': True, 'contention: 50 rounds per thread': True, 'contention: exactly one winner per round': True, 'contention: every loser FENCED trash-cas': True, 'contention: final revision==50': True, 'contention: trash_receipts==50': True} |
| R1.7a | valkey | aof-always | PASS | EVAL over 2000 declared KEYS: reply=2000 in 0.003s; last key=b'v' |
| R1.7b | valkey | aof-always | PASS | 8 MiB ARGV -> SET+STRLEN reply=8388608 in 0.013s; 64 MiB ARGV -> SET+STRLEN reply=67108864 in 0.095s; proto-max-bulk-len=[b'proto-max-bulk-len', b'536870912'] |
| R1.7c | valkey | aof-always | INFO | pre-kill EVALSHA=b'loaded-ok'; after kill9+restart EVALSHA -> error(NOSCRIPT No matching script.) (script cache not durable) |
| R1.7d | valkey | aof-always | PASS | FUNCTION LOAD ok; pre-kill FCALL=b'fn-ok'; after kill9+restart FCALL=b'fn-ok'; FUNCTION LIST=[[b'library_name', b'sfslib', b'engine', b'LUA', b'functions', [[b'name', b'sfs_fn', b'description', None, b'flags', []]]]] |
| R1.7e | valkey | aof-always | INFO | second client PING during the 8s EVAL (writes a start marker first) got error(BUSY Valkey is busy running a script. You can only call SCRIPT KILL or SHUTDOWN NOSAVE.) after 0.002s; SCRIPT KILL -> error(UNKILLABLE Sorry the script already executed write commands against the dataset. You can either wait the script termination or kill the server in a hard way using the SHUTDOWN NOSAVE command.); EVAL -> 28489999 |
| R1.5e-crash | valkey | aof-always | PASS | trial 1: in-flight=BUSY reply (BUSY Valkey is busy running a script. You can only call SCRIPT KILL or SHUTDOWN ) (confirmed=True); EVAL reply readable before kill=False; no state change after restart; trial 2: in-flight=BUSY reply (BUSY Valkey is busy running a script. You can only call SCRIPT KILL or SHUTDOWN ) (confirmed=True); EVAL reply readable before kill=False; no state change after restart |
| R1.5e-notify-acl-hazard | valkey | aof-always | INFO | plain PUBLISH as b'pub' -> error(NOPERM No permissions to access a channel); HAZARD reproduced: hazard script replied error(ERR ACL failure in script: No permissions to access a channel script: 9c3485c2deff710fe21223a73aafcf3d27bd1fc8, on @user_script:82.) after writes; head/events/receipts/reachable persisted (no rollback) |
| R1.5e-notify-acl | valkey | aof-always | PASS | ACL user reply=[b'ok', 1, b'notify-failed:ERR ACL failure in script: No permissions to access a channel']; state complete=True; duplicate retry=[b'duplicate', 1] zero_writes=True |
| R2.1 | kvrocks | sync | PASS | lost ACKed batches 0/1000 over 5 SIGKILL-after-last-ACK rounds; per-round lost=[0, 0, 0, 0, 0]; torn rounds=0; rounds with events beyond head=0 |
| R2.2 | kvrocks | sync | INFO | fsync-family syscalls=1501 over 300 ACKed single-batch writes (5.00 per write); counts={'fsync': 0, 'fdatasync': 1501, 'sync_file_range': 0}; attach=cap-add SYS_PTRACE |
| R2.1 | kvrocks | nosync | PASS | lost ACKed batches 0/1000 over 5 SIGKILL-after-last-ACK rounds; per-round lost=[0, 0, 0, 0, 0]; torn rounds=0; rounds with events beyond head=0 |
| R2.2 | kvrocks | nosync | INFO | fsync-family syscalls=0 over 300 ACKed single-batch writes (0.00 per write); counts={'fsync': 0, 'fdatasync': 0, 'sync_file_range': 0}; attach=cap-add SYS_PTRACE |
| R2.1 | redis | aof-always | PASS | lost ACKed batches 0/1000 over 5 SIGKILL-after-last-ACK rounds; per-round lost=[0, 0, 0, 0, 0]; torn rounds=0; rounds with events beyond head=0 |
| R2.2 | redis | aof-always | INFO | fsync-family syscalls=300 over 300 ACKed single-batch writes (1.00 per write); counts={'fsync': 0, 'fdatasync': 300, 'sync_file_range': 0}; attach=cap-add SYS_PTRACE |
| R2.1 | redis | aof-everysec | PASS | lost ACKed batches 0/1000 over 5 SIGKILL-after-last-ACK rounds; per-round lost=[0, 0, 0, 0, 0]; torn rounds=0; rounds with events beyond head=0 |
| R2.2 | redis | aof-everysec | INFO | fsync-family syscalls=2 over 300 ACKed single-batch writes (0.01 per write); counts={'fsync': 0, 'fdatasync': 2, 'sync_file_range': 0}; attach=cap-add SYS_PTRACE |
| R2.1 | redis | volatile | FAIL | lost ACKed batches 1000/1000 over 5 SIGKILL-after-last-ACK rounds; per-round lost=[200, 200, 200, 200, 200]; torn rounds=0; rounds with events beyond head=0 |
| R2.2 | redis | volatile | INFO | fsync-family syscalls=0 over 300 ACKed single-batch writes (0.00 per write); counts={'fsync': 0, 'fdatasync': 0, 'sync_file_range': 0}; attach=cap-add SYS_PTRACE |
| R2.1 | valkey | aof-always | PASS | lost ACKed batches 0/1000 over 5 SIGKILL-after-last-ACK rounds; per-round lost=[0, 0, 0, 0, 0]; torn rounds=0; rounds with events beyond head=0 |
| R2.2 | valkey | aof-always | INFO | fsync-family syscalls=300 over 300 ACKed single-batch writes (1.00 per write); counts={'fsync': 0, 'fdatasync': 300, 'sync_file_range': 0}; attach=cap-add SYS_PTRACE |
| R2.1 | valkey | aof-everysec | PASS | lost ACKed batches 0/1000 over 5 SIGKILL-after-last-ACK rounds; per-round lost=[0, 0, 0, 0, 0]; torn rounds=0; rounds with events beyond head=0 |
| R2.2 | valkey | aof-everysec | INFO | fsync-family syscalls=2 over 300 ACKed single-batch writes (0.01 per write); counts={'fsync': 0, 'fdatasync': 2, 'sync_file_range': 0}; attach=cap-add SYS_PTRACE |
| R2.1 | valkey | volatile | FAIL | lost ACKed batches 1000/1000 over 5 SIGKILL-after-last-ACK rounds; per-round lost=[200, 200, 200, 200, 200]; torn rounds=0; rounds with events beyond head=0 |
| R2.2 | valkey | volatile | INFO | fsync-family syscalls=0 over 300 ACKed single-batch writes (0.00 per write); counts={'fsync': 0, 'fdatasync': 0, 'sync_file_range': 0}; attach=cap-add SYS_PTRACE |
| R2.3 | kvrocks | sync | FAIL | in-flight trials=3/3; trial 1 in flight (busy observed): head=0 keys=337 PARTIAL/RESTART-FAIL; trial 2 in flight (busy observed): head=0 keys=624 PARTIAL/RESTART-FAIL; trial 3 in flight (busy observed): head=0 keys=640 PARTIAL/RESTART-FAIL |
| R2.4 | kvrocks | sync | PASS | exactly-once with a complete batch in 10/10; first attempt applied=5, not applied=5 (both branches exercised=True) |
| R2.3 | redis | aof-always | PASS | in-flight trials=3/3; trial 1 in flight (busy observed): head=0 keys=0 atomic; trial 2 in flight (busy observed): head=0 keys=0 atomic; trial 3 in flight (busy observed): head=0 keys=0 atomic |
| R2.4 | redis | aof-always | PASS | exactly-once with a complete batch in 10/10; first attempt applied=5, not applied=5 (both branches exercised=True) |
| R2.3 | valkey | aof-always | PASS | in-flight trials=3/3; trial 1 in flight (busy observed): head=0 keys=0 atomic; trial 2 in flight (busy observed): head=0 keys=0 atomic; trial 3 in flight (busy observed): head=0 keys=0 atomic |
| R2.4 | valkey | aof-always | PASS | exactly-once with a complete batch in 10/10; first attempt applied=5, not applied=5 (both branches exercised=True) |
| R8.1 | kvrocks | sync | INFO | proto-max-bulk-len = 536870912; bulk/proto-named params: {'proto-max-bulk-len': '536870912', 'tls-protocols': ''} |
| R8.6 | kvrocks | sync | UNSUPPORTED | CONFIG GET maxmemory-policy -> empty reply (parameter not exposed); CONFIG GET maxmemory -> empty reply (parameter not exposed); adapter cannot verify noeviction through CONFIG GET |
| R8.2 | kvrocks | sync | PASS | 1 MiB single key: SET 0.00s (max PING 0.3 ms, 1 pings), GET 0.00s (max PING 0.2 ms), sha256 match |
| R8.2 | kvrocks | sync | PASS | 16 MiB single key: SET 0.03s (max PING 2.2 ms, 3 pings), GET 0.01s (max PING 0.4 ms), sha256 match |
| R8.2 | kvrocks | sync | PASS | 64 MiB single key: SET 0.14s (max PING 1.6 ms, 12 pings), GET 0.04s (max PING 0.8 ms), sha256 match |
| R8.2 | kvrocks | sync | PASS | 256 MiB single key: SET 0.73s (max PING 2.3 ms, 61 pings), GET 0.26s (max PING 2.0 ms), sha256 match |
| R8.3 | kvrocks | sync | PASS | 64 MiB as 64 x 1 MiB keys, pipeline 8: SET 0.28s (max PING 2.4 ms, 25 pings), GET 0.05s (max PING 12.2 ms), reassembly sha256 match |
| R8.3 | kvrocks | sync | PASS | 256 MiB as 256 x 1 MiB keys, pipeline 8: SET 0.84s (max PING 9.5 ms, 71 pings), GET 0.27s (max PING 2.3 ms), reassembly sha256 match |
| R8.1 | redis | aof-always | INFO | proto-max-bulk-len = 536870912; bulk/proto-named params: {'tls-protocols': '', 'proto-max-bulk-len': '536870912'} |
| R8.6 | redis | aof-always | INFO | maxmemory-policy = noeviction; maxmemory = 0; adapter can read the policy via CONFIG GET |
| R8.2 | redis | aof-always | PASS | 1 MiB single key: SET 0.00s (max PING 0.3 ms, 1 pings), GET 0.00s (max PING 0.2 ms), sha256 match |
| R8.2 | redis | aof-always | PASS | 16 MiB single key: SET 0.03s (max PING 13.2 ms, 2 pings), GET 0.01s (max PING 0.2 ms), sha256 match |
| R8.2 | redis | aof-always | PASS | 64 MiB single key: SET 0.08s (max PING 41.4 ms, 4 pings), GET 0.02s (max PING 1.0 ms), sha256 match |
| R8.2 | redis | aof-always | PASS | 256 MiB single key: SET 0.27s (max PING 141.7 ms, 11 pings), GET 0.08s (max PING 5.7 ms), sha256 match |
| R8.3 | redis | aof-always | PASS | 64 MiB as 64 x 1 MiB keys, pipeline 8: SET 0.12s (max PING 4.5 ms, 9 pings), GET 0.04s (max PING 0.5 ms), reassembly sha256 match |
| R8.3 | redis | aof-always | PASS | 256 MiB as 256 x 1 MiB keys, pipeline 8: SET 0.49s (max PING 7.7 ms, 35 pings), GET 0.18s (max PING 0.9 ms), reassembly sha256 match |
| R8.1 | valkey | aof-always | INFO | proto-max-bulk-len = 536870912; bulk/proto-named params: {'proto-max-bulk-len': '536870912', 'tls-protocols': ''} |
| R8.6 | valkey | aof-always | INFO | maxmemory-policy = noeviction; maxmemory = 0; adapter can read the policy via CONFIG GET |
| R8.2 | valkey | aof-always | PASS | 1 MiB single key: SET 0.00s (max PING 0.3 ms, 1 pings), GET 0.00s (max PING 0.2 ms), sha256 match |
| R8.2 | valkey | aof-always | PASS | 16 MiB single key: SET 0.01s (max PING 2.8 ms, 2 pings), GET 0.01s (max PING 0.4 ms), sha256 match |
| R8.2 | valkey | aof-always | PASS | 64 MiB single key: SET 0.05s (max PING 16.3 ms, 4 pings), GET 0.02s (max PING 1.2 ms), sha256 match |
| R8.2 | valkey | aof-always | PASS | 256 MiB single key: SET 0.17s (max PING 85.9 ms, 8 pings), GET 0.08s (max PING 11.9 ms), sha256 match |
| R8.3 | valkey | aof-always | PASS | 64 MiB as 64 x 1 MiB keys, pipeline 8: SET 0.17s (max PING 5.7 ms, 12 pings), GET 0.05s (max PING 0.4 ms), reassembly sha256 match |
| R8.3 | valkey | aof-always | PASS | 256 MiB as 256 x 1 MiB keys, pipeline 8: SET 0.69s (max PING 8.4 ms, 46 pings), GET 0.18s (max PING 0.8 ms), reassembly sha256 match |
| R8.4 | kvrocks | sync-lowram | PASS | [kvrocks sync-lowram mem=700m] 64 MiB single key: SET 64 MiB ok in 0.10s (max PING 1.4 ms) \| container running \| MemUsage 147.1MiB / 700MiB \| verify: 1 values hash-checked (sampled) |
| R8.4 | kvrocks | sync-lowram | FAIL | [kvrocks sync-lowram mem=700m] 256 MiB single key: SET 256 MiB failed after 0.21s: ConnectionClosed: server closed connection \| container EXITED (OOMKilled=True, ExitCode=137) \| MemUsage n/a \| verify: skipped: container not running |
| R8.4 | kvrocks | sync-lowram | PASS | [kvrocks sync-lowram mem=700m] 256 MiB chunked (1 MiB keys): 256 x 1 MiB chunks SET in 0.60s (max PING 1.4 ms) \| container running \| MemUsage 46.55MiB / 700MiB \| verify: 3 values hash-checked (sampled) \| FRESH container: previous one exited, earlier data absent |
| R8.4 | kvrocks | sync-lowram | PASS | [kvrocks sync-lowram mem=700m] ~1.5 GiB dataset (1 MiB keys): 1536 x 1 MiB chunks SET in 6.01s (max PING 19.2 ms) \| container running \| MemUsage 96.88MiB / 700MiB \| verify: 6 values hash-checked (sampled) |
| R8.4 | kvrocks | sync-lowram | PASS | [kvrocks sync-lowram mem=512m] 64 MiB single key: SET 64 MiB ok in 0.13s (max PING 1.6 ms) \| container running \| MemUsage 147.2MiB / 512MiB \| verify: 1 values hash-checked (sampled) |
| R8.4 | kvrocks | sync-lowram | FAIL | [kvrocks sync-lowram mem=512m] 256 MiB single key: SET 256 MiB failed after 0.19s: ConnectionClosed: server closed connection \| container EXITED (OOMKilled=True, ExitCode=137) \| MemUsage n/a \| verify: skipped: container not running |
| R8.4 | kvrocks | sync-lowram | PASS | [kvrocks sync-lowram mem=512m] 256 MiB chunked (1 MiB keys): 256 x 1 MiB chunks SET in 0.64s (max PING 4.2 ms) \| container running \| MemUsage 49.04MiB / 512MiB \| verify: 3 values hash-checked (sampled) \| FRESH container: previous one exited, earlier data absent |
| R8.4 | kvrocks | sync-lowram | PASS | [kvrocks sync-lowram mem=512m] ~1.5 GiB dataset (1 MiB keys): 1536 x 1 MiB chunks SET in 4.95s (max PING 1.7 ms) \| container running \| MemUsage 95.4MiB / 512MiB \| verify: 6 values hash-checked (sampled) |
| R8.4 | redis | aof-always | PASS | [redis aof-always mem=700m maxmemory=450mb noeviction] 64 MiB single key: SET 64 MiB ok in 0.05s (max PING 17.8 ms) \| container running \| MemUsage 70.02MiB / 700MiB \| verify: 1 values hash-checked (sampled) |
| R8.4 | redis | aof-always | LIMIT | [redis aof-always mem=700m maxmemory=450mb noeviction] 256 MiB single key: SET 256 MiB failed after 0.12s: RespError: OOM command not allowed when used memory > 'maxmemory'. \| container running \| MemUsage 69.65MiB / 700MiB \| verify: 1 values hash-checked (sampled) |
| R8.4 | redis | aof-always | PASS | [redis aof-always mem=700m maxmemory=450mb noeviction] 256 MiB chunked (1 MiB keys): 256 x 1 MiB chunks SET in 0.57s (max PING 6.4 ms) \| container running \| MemUsage 357.4MiB / 700MiB \| verify: 4 values hash-checked (sampled) |
| R8.4 | redis | aof-always | LIMIT | [redis aof-always mem=700m maxmemory=450mb noeviction] ~1.5 GiB dataset (1 MiB keys): 38/1536 x 1 MiB chunks SET in 0.12s before error: RespError: OOM command not allowed when used memory > 'maxmemory'. \| container running \| MemUsage 398.6MiB / 700MiB \| verify: 7 values hash-checked (sampled) |
| R8.4 | valkey | aof-always | PASS | [valkey aof-always mem=700m maxmemory=450mb noeviction] 64 MiB single key: SET 64 MiB ok in 0.05s (max PING 22.2 ms) \| container running \| MemUsage 69.34MiB / 700MiB \| verify: 1 values hash-checked (sampled) |
| R8.4 | valkey | aof-always | LIMIT | [valkey aof-always mem=700m maxmemory=450mb noeviction] 256 MiB single key: SET 256 MiB failed after 0.11s: RespError: OOM command not allowed when used memory > 'maxmemory'. \| container running \| MemUsage 69.1MiB / 700MiB \| verify: 1 values hash-checked (sampled) |
| R8.4 | valkey | aof-always | PASS | [valkey aof-always mem=700m maxmemory=450mb noeviction] 256 MiB chunked (1 MiB keys): 256 x 1 MiB chunks SET in 0.55s (max PING 4.3 ms) \| container running \| MemUsage 356MiB / 700MiB \| verify: 4 values hash-checked (sampled) |
| R8.4 | valkey | aof-always | LIMIT | [valkey aof-always mem=700m maxmemory=450mb noeviction] ~1.5 GiB dataset (1 MiB keys): 38/1536 x 1 MiB chunks SET in 0.12s before error: RespError: OOM command not allowed when used memory > 'maxmemory'. \| container running \| MemUsage 397.7MiB / 700MiB \| verify: 7 values hash-checked (sampled) |
| R8.5 | kvrocks | sync | INFO | [kvrocks sync mem=2g (default block cache)] rocksdb.block_cache_size = 4096 |
| R8.5 | kvrocks | sync | PASS | [kvrocks sync mem=2g (default block cache)] write 1 GiB (1 MiB keys): 1024 x 1 MiB chunks SET in 2.94s (max PING 3.8 ms) \| container running \| MemUsage 111.2MiB / 2GiB \| verify: 3 values hash-checked (sampled) |
| R8.5 | kvrocks | sync | PASS | [kvrocks sync mem=2g (default block cache)] read back 1 GiB: read back in 2.40s (max PING 7.5 ms): 1024 values hash-checked (full) \| container running \| MemUsage 1.361GiB / 2GiB \| verify: 3 values hash-checked (sampled) |
| R8.5 | kvrocks | sync | INFO | [kvrocks sync mem=2g block_cache=512] rocksdb.block_cache_size = 512 |
| R8.5 | kvrocks | sync | PASS | [kvrocks sync mem=2g block_cache=512] write 1 GiB (1 MiB keys): 1024 x 1 MiB chunks SET in 2.74s (max PING 1.7 ms) \| container running \| MemUsage 126.7MiB / 2GiB \| verify: 3 values hash-checked (sampled) |
| R8.5 | kvrocks | sync | PASS | [kvrocks sync mem=2g block_cache=512] read back 1 GiB: read back in 1.58s (max PING 2.6 ms): 1024 values hash-checked (full) \| container running \| MemUsage 628.7MiB / 2GiB \| verify: 3 values hash-checked (sampled) |
| R8.5 | redis | aof-always | PASS | [redis aof-always mem=2g maxmemory=1500mb noeviction] write 1 GiB (1 MiB keys): 1024 x 1 MiB chunks SET in 2.10s (max PING 13.8 ms) \| container running \| MemUsage 1.114GiB / 2GiB \| verify: 3 values hash-checked (sampled) |
| R8.5 | redis | aof-always | PASS | [redis aof-always mem=2g maxmemory=1500mb noeviction] read back 1 GiB: read back in 1.32s (max PING 4.3 ms): 1024 values hash-checked (full) \| container running \| MemUsage 1.118GiB / 2GiB \| verify: 3 values hash-checked (sampled) |
| R8.5 | valkey | aof-always | PASS | [valkey aof-always mem=2g maxmemory=1500mb noeviction] write 1 GiB (1 MiB keys): 1024 x 1 MiB chunks SET in 2.00s (max PING 6.3 ms) \| container running \| MemUsage 1.114GiB / 2GiB \| verify: 3 values hash-checked (sampled) |
| R8.5 | valkey | aof-always | PASS | [valkey aof-always mem=2g maxmemory=1500mb noeviction] read back 1 GiB: read back in 1.34s (max PING 3.9 ms): 1024 values hash-checked (full) \| container running \| MemUsage 1.118GiB / 2GiB \| verify: 3 values hash-checked (sampled) |
| R1.9 | kvrocks | - | INFO | not applicable: Kvrocks has no maxmemory limit (R8.6); disk-full behavior is out of scope |
| R1.9-over-eval | redis | aof-always | PASS | over limit, eval: refused (OOM command not allowed when used memory > 'maxmemory'. script: 66c6bd23974dd66be8dd25f57b967ad9abe157c9, on @user_scrip); head=0 events=0/3 receipt=None; used_memory 25110704 -> 25215040, maxmemory 24012688 |
| R1.9-over-shebang | redis | aof-always | PASS | over limit, shebang: refused (OOM command not allowed when used memory > 'maxmemory'.); head=0 events=0/3 receipt=None; used_memory 25239792 -> 25239728, maxmemory 24191152 |
| R1.9-over-fcall | redis | aof-always | PASS | over limit, fcall: refused (OOM command not allowed when used memory > 'maxmemory'.); head=0 events=0/3 receipt=None; used_memory 25239792 -> 25239728, maxmemory 24191152 |
| R1.9-edge-eval | redis | aof-always | PASS | edge limit, eval: applied (1); head=1 events=3/3 receipt=b'1'; used_memory 24912040 -> 30749608, maxmemory 25165824 |
| R1.9-edge-shebang | redis | aof-always | PASS | edge limit, shebang: applied (1); head=1 events=3/3 receipt=b'1'; used_memory 24850824 -> 29308848, maxmemory 25165824 |
| R1.9-edge-fcall | redis | aof-always | PASS | edge limit, fcall: applied (1); head=1 events=3/3 receipt=b'1'; used_memory 25048728 -> 30836960, maxmemory 25165824 |
| R1.9-over-eval | valkey | aof-always | PASS | over limit, eval: refused (OOM command not allowed when used memory > 'maxmemory'. script: 66c6bd23974dd66be8dd25f57b967ad9abe157c9, on @user_scrip); head=0 events=0/3 receipt=None; used_memory 25003888 -> 25103200, maxmemory 23905872 |
| R1.9-over-shebang | valkey | aof-always | PASS | over limit, shebang: refused (OOM command not allowed when used memory > 'maxmemory'.); head=0 events=0/3 receipt=None; used_memory 25127952 -> 25127888, maxmemory 24079312 |
| R1.9-over-fcall | valkey | aof-always | PASS | over limit, fcall: refused (OOM command not allowed when used memory > 'maxmemory'.); head=0 events=0/3 receipt=None; used_memory 25127952 -> 25127888, maxmemory 24079312 |
| R1.9-edge-eval | valkey | aof-always | PASS | edge limit, eval: applied (1); head=1 events=3/3 receipt=b'1'; used_memory 24800224 -> 28806744, maxmemory 25165824 |
| R1.9-edge-shebang | valkey | aof-always | PASS | edge limit, shebang: applied (1); head=1 events=3/3 receipt=b'1'; used_memory 24874416 -> 28807264, maxmemory 25165824 |
| R1.9-edge-fcall | valkey | aof-always | PASS | edge limit, fcall: applied (1); head=1 events=3/3 receipt=b'1'; used_memory 24874928 -> 28831944, maxmemory 25165824 |
| R7.1 | kvrocks | sync | PASS | 100/100 messages delivered, order and bytes exact=True; PUBLISH receiver counts=[1] |
| R7.2 | kvrocks | sync | PASS | SET+PUBLISH in one EVAL: script PUBLISH returned 1; subscriber got the message; SET visible from another conn after receipt=True |
| R7.2 | kvrocks | sync | INFO | script that raises after SET+PUBLISH: EVAL reply='ERR running script (call to f_5f7e34d05c9395dda46f720ffba7142c6b5baac4): @user_script:1: user_script:1: boom'; message delivered=True; key after error=b'v-err' (writes are not rolled back when value is b'v-err') |
| R7.3 | kvrocks | sync | INFO | 10 messages published while unsubscribed (receivers=[0]); after resubscribe the first message was the sentinel, so missed messages were not replayed |
| R7.6 | kvrocks | sync | UNSUPPORTED | CONFIG SET notify-keyspace-events rejected: ERR CONFIG SET 'notify-keyspace-events' error: Unsupported CONFIG parameter: notify-keyspace-events |
| R7.5 | kvrocks | sync | UNSUPPORTED | CONFIG SET client-output-buffer-limit rejected: ERR CONFIG SET 'client-output-buffer-limit' error: Unsupported CONFIG parameter: client-output-buffer-limit; published 320 x 64 KiB in 0.228s (last receiver count=1); subscriber dropped by server=False; subscriber then read 320 of the 64 KiB messages (+530 wait-probe messages) and saw read timeout 5s (socket still open from the client view) |
| R7.4 | kvrocks | sync | INFO | SIGKILL: subscriber detection ConnectionClosed after 0.000s (server closed connection) |
| R7.4 | kvrocks | sync | PASS | after SIGKILL+restart: resubscribe on a new connection, receivers=1, message delivered=True |
| R7.4 | kvrocks | sync | INFO | SIGTERM: exited after 0.16s, ExitCode=0; subscriber detection ConnectionClosed after 0.000s (server closed connection) |
| R7.4 | kvrocks | sync | PASS | after SIGTERM+restart: resubscribe on a new connection, receivers=1, message delivered=True |
| R7.7a | kvrocks | sync | PASS | XRANGE '<v+1>-0'..'<t>-18446744073709551615' matched expected id lists for 6 (after,target] pairs; an end of '20-0' returns 60 of 60 entries (splits batch 20) |
| R7.7b | kvrocks | sync | PASS | XADD with ids <= last id 50-0 rejected for 3 attempts; XLEN unchanged=True; replies=[('50-0', 'ERR Invalid argument: The ID specified in XADD is equal or smaller than the target stream top item'), ('49-0', 'ERR Invalid argument: The ID specified in XADD is equal or smaller than the target stream top item'), ('1-0', 'ERR Invalid argument: The ID specified in XADD is equal or smaller than the target stream top item')] |
| R7.7c | kvrocks | sync | PASS | XLEN=150, full XRANGE=150, expected=150 |
| R7.7d | kvrocks | sync | PASS | XTRIM MINID 20-0 removed 59 (expected 59); repeat removed 0; remaining ids equal versions 20..50 exactly=True (remaining 91) |
| R7.7e | kvrocks | sync | PASS | XREAD BLOCK 2000 from 50-0: reply [[b'sfs1040:r7:stream', [[b'51-0', [b'payload', b'wake']]]]] 0.8 ms after XADD; reader observed blocked (cmd=xread, no reply yet) before XADD=True |
| R7.8 | kvrocks | sync | PASS | ZRANGEBYSCORE (after,target] matched for 4 ranges; ZREMRANGEBYSCORE -inf (20 removed 59 (expected 59); remaining ZCARD=91 members match=True |
| R7.9 | kvrocks | sync | PASS | after SIGKILL+restart: stream XLEN 92 -> 92, zset ZCARD 91 -> 91, XRANGE and ZRANGE digests equal=True |
| R7.1 | redis | aof-always | PASS | 100/100 messages delivered, order and bytes exact=True; PUBLISH receiver counts=[1] |
| R7.2 | redis | aof-always | PASS | SET+PUBLISH in one EVAL: script PUBLISH returned 1; subscriber got the message; SET visible from another conn after receipt=True |
| R7.2 | redis | aof-always | INFO | script that raises after SET+PUBLISH: EVAL reply='ERR user_script:1: boom script: 5f7e34d05c9395dda46f720ffba7142c6b5baac4, on @user_script:1.'; message delivered=True; key after error=b'v-err' (writes are not rolled back when value is b'v-err') |
| R7.3 | redis | aof-always | INFO | 10 messages published while unsubscribed (receivers=[0]); after resubscribe the first message was the sentinel, so missed messages were not replayed |
| R7.6 | redis | aof-always | PASS | keyspace notification delivered: channel=b'__keyspace@0__:sfs1040:r7:ks:key' payload=b'set' |
| R7.5 | redis | aof-always | PASS | CONFIG SET client-output-buffer-limit accepted; published 101 x 64 KiB in 0.014s (last receiver count=0); subscriber dropped by server=True; subscriber then read 83 of the 64 KiB messages (+0 wait-probe messages) and saw ConnectionClosed after 0.00s |
| R7.4 | redis | aof-always | INFO | SIGKILL: subscriber detection ConnectionClosed after 0.000s (server closed connection) |
| R7.4 | redis | aof-always | PASS | after SIGKILL+restart: resubscribe on a new connection, receivers=1, message delivered=True |
| R7.4 | redis | aof-always | INFO | SIGTERM: exited after 0.16s, ExitCode=0; subscriber detection ConnectionClosed after 0.000s (server closed connection) |
| R7.4 | redis | aof-always | PASS | after SIGTERM+restart: resubscribe on a new connection, receivers=1, message delivered=True |
| R7.7a | redis | aof-always | PASS | XRANGE '<v+1>-0'..'<t>-18446744073709551615' matched expected id lists for 6 (after,target] pairs; an end of '20-0' returns 60 of 60 entries (splits batch 20) |
| R7.7b | redis | aof-always | PASS | XADD with ids <= last id 50-0 rejected for 3 attempts; XLEN unchanged=True; replies=[('50-0', 'ERR The ID specified in XADD is equal or smaller than the target stream top item'), ('49-0', 'ERR The ID specified in XADD is equal or smaller than the target stream top item'), ('1-0', 'ERR The ID specified in XADD is equal or smaller than the target stream top item')] |
| R7.7c | redis | aof-always | PASS | XLEN=150, full XRANGE=150, expected=150 |
| R7.7d | redis | aof-always | PASS | XTRIM MINID 20-0 removed 59 (expected 59); repeat removed 0; remaining ids equal versions 20..50 exactly=True (remaining 91) |
| R7.7e | redis | aof-always | PASS | XREAD BLOCK 2000 from 50-0: reply [[b'sfs1040:r7:stream', [[b'51-0', [b'payload', b'wake']]]]] 3.7 ms after XADD; reader observed blocked (cmd=xread, no reply yet) before XADD=True |
| R7.8 | redis | aof-always | PASS | ZRANGEBYSCORE (after,target] matched for 4 ranges; ZREMRANGEBYSCORE -inf (20 removed 59 (expected 59); remaining ZCARD=91 members match=True |
| R7.9 | redis | aof-always | PASS | after SIGKILL+restart: stream XLEN 92 -> 92, zset ZCARD 91 -> 91, XRANGE and ZRANGE digests equal=True |
| R7.1 | valkey | aof-always | PASS | 100/100 messages delivered, order and bytes exact=True; PUBLISH receiver counts=[1] |
| R7.2 | valkey | aof-always | PASS | SET+PUBLISH in one EVAL: script PUBLISH returned 1; subscriber got the message; SET visible from another conn after receipt=True |
| R7.2 | valkey | aof-always | INFO | script that raises after SET+PUBLISH: EVAL reply='ERR user_script:1: boom script: 5f7e34d05c9395dda46f720ffba7142c6b5baac4, on @user_script:1.'; message delivered=True; key after error=b'v-err' (writes are not rolled back when value is b'v-err') |
| R7.3 | valkey | aof-always | INFO | 10 messages published while unsubscribed (receivers=[0]); after resubscribe the first message was the sentinel, so missed messages were not replayed |
| R7.6 | valkey | aof-always | PASS | keyspace notification delivered: channel=b'__keyspace@0__:sfs1040:r7:ks:key' payload=b'set' |
| R7.5 | valkey | aof-always | PASS | CONFIG SET client-output-buffer-limit accepted; published 101 x 64 KiB in 0.016s (last receiver count=0); subscriber dropped by server=True; subscriber then read 83 of the 64 KiB messages (+0 wait-probe messages) and saw ConnectionClosed after 0.00s |
| R7.4 | valkey | aof-always | INFO | SIGKILL: subscriber detection ConnectionClosed after 0.000s (server closed connection) |
| R7.4 | valkey | aof-always | PASS | after SIGKILL+restart: resubscribe on a new connection, receivers=1, message delivered=True |
| R7.4 | valkey | aof-always | INFO | SIGTERM: exited after 0.14s, ExitCode=0; subscriber detection ConnectionClosed after 0.000s (server closed connection) |
| R7.4 | valkey | aof-always | PASS | after SIGTERM+restart: resubscribe on a new connection, receivers=1, message delivered=True |
| R7.7a | valkey | aof-always | PASS | XRANGE '<v+1>-0'..'<t>-18446744073709551615' matched expected id lists for 6 (after,target] pairs; an end of '20-0' returns 60 of 60 entries (splits batch 20) |
| R7.7b | valkey | aof-always | PASS | XADD with ids <= last id 50-0 rejected for 3 attempts; XLEN unchanged=True; replies=[('50-0', 'ERR The ID specified in XADD is equal or smaller than the target stream top item'), ('49-0', 'ERR The ID specified in XADD is equal or smaller than the target stream top item'), ('1-0', 'ERR The ID specified in XADD is equal or smaller than the target stream top item')] |
| R7.7c | valkey | aof-always | PASS | XLEN=150, full XRANGE=150, expected=150 |
| R7.7d | valkey | aof-always | PASS | XTRIM MINID 20-0 removed 59 (expected 59); repeat removed 0; remaining ids equal versions 20..50 exactly=True (remaining 91) |
| R7.7e | valkey | aof-always | PASS | XREAD BLOCK 2000 from 50-0: reply [[b'sfs1040:r7:stream', [[b'51-0', [b'payload', b'wake']]]]] 1.9 ms after XADD; reader observed blocked (cmd=xread, no reply yet) before XADD=True |
| R7.8 | valkey | aof-always | PASS | ZRANGEBYSCORE (after,target] matched for 4 ranges; ZREMRANGEBYSCORE -inf (20 removed 59 (expected 59); remaining ZCARD=91 members match=True |
| R7.9 | valkey | aof-always | PASS | after SIGKILL+restart: stream XLEN 92 -> 92, zset ZCARD 91 -> 91, XRANGE and ZRANGE digests equal=True |
| R3.1-declared | kvrocks | sync | PASS | 4x500 scripts with declared keys: ok=2000 errors=0 duplicate versions=0 head=2000 XLEN=4000 receipts=2000 |
| R3.1-undeclared | kvrocks | sync | FAIL | 4x500 scripts with undeclared keys: ok=1717 errors=283 duplicate versions=330 head=1389 XLEN=2501 receipts=1340; first error: ERR running script (call to f_bed05067d9a0b82351248f7d031c3d71283fa119): @user_script:3: Invalid argument: The ID specified in XADD is equal or smaller than the target stream top item |
| R3.3 | kvrocks | sync | FAIL | another client read the script's uncommitted marker while it ran (dirty read) |
| R3.3 | kvrocks | sync | FAIL | another client read the script's uncommitted marker while it ran (dirty read) |
| R3.2 | kvrocks | - | FAIL | 2/2 kills landed mid-script; partial state persisted in 2 (marker present, completion counter absent) |
| R3.4 | kvrocks | sync | INFO | 1500000-command EXEC polled 1 times at 1 ms: first key visible with last key absent in 0 samples; EXEC reply has 1500001 entries |
| R3.1-declared | redis | aof-always | PASS | 4x500 scripts with declared keys: ok=2000 errors=0 duplicate versions=0 head=2000 XLEN=4000 receipts=2000 |
| R3.1-undeclared | redis | aof-always | PASS | 4x500 scripts with undeclared keys: ok=2000 errors=0 duplicate versions=0 head=2000 XLEN=4000 receipts=2000 |
| R3.3 | redis | aof-always | PASS | no dirty read; other clients were blocked while the script ran (BUSY reply=True, probe timeouts with the reply unread=True) |
| R3.3 | redis | aof-always | PASS | no dirty read; other clients were blocked while the script ran (BUSY reply=True, probe timeouts with the reply unread=True) |
| R3.2 | redis | - | PASS | 2/2 kills landed mid-script; no partial state survived restart |
| R3.4 | redis | aof-always | INFO | 1500000-command EXEC polled 1 times at 1 ms: first key visible with last key absent in 0 samples; EXEC reply has 1500001 entries |
| R3.1-declared | valkey | aof-always | PASS | 4x500 scripts with declared keys: ok=2000 errors=0 duplicate versions=0 head=2000 XLEN=4000 receipts=2000 |
| R3.1-undeclared | valkey | aof-always | PASS | 4x500 scripts with undeclared keys: ok=2000 errors=0 duplicate versions=0 head=2000 XLEN=4000 receipts=2000 |
| R3.3 | valkey | aof-always | PASS | no dirty read; other clients were blocked while the script ran (BUSY reply=True, probe timeouts with the reply unread=True) |
| R3.3 | valkey | aof-always | PASS | no dirty read; other clients were blocked while the script ran (BUSY reply=True, probe timeouts with the reply unread=True) |
| R3.2 | valkey | - | PASS | 2/2 kills landed mid-script; no partial state survived restart |
| R3.4 | valkey | aof-always | INFO | 1500000-command EXEC polled 1 times at 1 ms: first key visible with last key absent in 0 samples; EXEC reply has 1500001 entries |
| R4.1 | kvrocks | sync | PASS | EVAL with TIME then SET then return succeeded; SET value matches script TIME=True; script TIME minus client clock midpoint -0.5 ms (EVAL round trip 1.3 ms); TIME outside script minus script TIME +1.3 ms |
| R4.2 | kvrocks | sync | PASS | tokens A=1 B=2 A=3; takeover 13 ms after A's last expiry (29 acquire attempts); stale renew=0, stale publish=0, stale holder after loss renew=0, publish=0; checks failed: none |
| R4.8 | kvrocks | sync | PASS | shared A/B granted at gen 0; excl refused with shared present; releases -> gen 2; excl granted, shared/excl refused while held; excl granted 13 ms after shared lease expiry (gen 4); checks failed: none |
| R4.3 | kvrocks | sync | LIMIT | DBSIZE immediately after 50 persistent SETs = 0; did NOT reach 50 within 5 s |
| R4.3 | kvrocks | sync | LIMIT | DBSIZE = 0 before expiry (live 252) and 0 after expiry (live 50); stale-by-expiry keys counted: -50 |
| R4.3 | kvrocks | sync | LIMIT | INFO keyspace db0 = keys=0,expires=0,avg_ttl=0,expired=0 (live expected 50 after expiry; counter matched live count before expiry=False) |
| R4.3 | kvrocks | sync | PASS | KEYS r43:* returned 0 expired names and 50/50 live persistent keys (value reads not performed) |
| R4.3 | kvrocks | sync | PASS | SCAN MATCH r43:* returned 0 expired names and 50/50 live persistent keys over full cursor walk |
| R4.3 | kvrocks | sync | PASS | EXISTS r43:k = 0 after expiry |
| R4.3 | kvrocks | sync | PASS | TTL r43:k = -2; PTTL r43:k = -2 (expected -2 for both) |
| R4.3 | kvrocks | sync | PASS | EVAL redis.call('GET') on r43:k returned None |
| R4.3 | kvrocks | sync | PASS | GET r43:k = None; GET r43:bulk:0 = None |
| R4.4 | kvrocks | sync | PASS | 10/10 keys absent on server TIME; first-absent minus (accept + 1000 ms): min 0.7, median 3.9, max 8.5 ms; absent before accept + 1000 ms: 0; early-expiry resolution is the poll cadence (median 12.72 ms) |
| R4.5 | kvrocks | sync | INFO | SELECT 0 -> 'OK' |
| R4.5 | kvrocks | sync | INFO | SELECT 1 -> 'OK' |
| R4.5 | kvrocks | sync | INFO | SELECT 15 -> 'OK' |
| R4.5 | kvrocks | sync | FAIL | SELECT 1 accepted; after SET in db1 and SET in db0, db0 GET=b'db1' and db1 GET=b'db1'; isolated=False |
| R4.5 | kvrocks | sync | INFO | admin NAMESPACE ADD ns1 tok1 -> 'OK' |
| R4.5 | kvrocks | sync | PASS | AUTH tok1 SET/GET own=b'nsval'; ns GET of admin key=None; admin GET of ns key=None; admin GET of admin key='adminval' |
| R4.6 | kvrocks | sync | INFO | admin CONFIG GET rocksdb.write_options.sync -> ['rocksdb.write_options.sync', 'yes'] |
| R4.6 | kvrocks | sync | LIMIT | namespace user CONFIG GET rocksdb.write_options.sync denied: ERR admin permission required to perform the command |
| R4.6 | kvrocks | sync | INFO | namespace user INFO readable (5637 bytes) |
| R4.6 | kvrocks | sync | INFO | namespace user NAMESPACE GET ns1 -> error 'ERR admin permission required to perform the command' |
| R4.7 | kvrocks | sync | UNSUPPORTED | WAITAOF 1 0 2500 -> error 'ERR unknown command `WAITAOF`, with args beginning with: `1`, `0`, `2500`' |
| R4.1 | redis | aof-always | PASS | EVAL with TIME then SET then return succeeded; SET value matches script TIME=True; script TIME minus client clock midpoint -0.7 ms (EVAL round trip 1.8 ms); TIME outside script minus script TIME +1.8 ms |
| R4.2 | redis | aof-always | PASS | tokens A=1 B=2 A=3; takeover 18 ms after A's last expiry (29 acquire attempts); stale renew=0, stale publish=0, stale holder after loss renew=0, publish=0; checks failed: none |
| R4.8 | redis | aof-always | PASS | shared A/B granted at gen 0; excl refused with shared present; releases -> gen 2; excl granted, shared/excl refused while held; excl granted 51 ms after shared lease expiry (gen 4); checks failed: none |
| R4.3 | redis | aof-always | PASS | DBSIZE immediately after 50 persistent SETs = 50; converged to 50 after 0.1 ms |
| R4.3 | redis | aof-always | LIMIT | DBSIZE = 252 before expiry (live 252) and 251 after expiry (live 50); stale-by-expiry keys counted: 201 |
| R4.3 | redis | aof-always | LIMIT | INFO keyspace db0 = keys=251,expires=201,avg_ttl=231,subexpiry=0 (live expected 50 after expiry; counter matched live count before expiry=True) |
| R4.3 | redis | aof-always | PASS | KEYS r43:* returned 0 expired names and 50/50 live persistent keys (value reads not performed) |
| R4.3 | redis | aof-always | PASS | SCAN MATCH r43:* returned 0 expired names and 50/50 live persistent keys over full cursor walk |
| R4.3 | redis | aof-always | PASS | EXISTS r43:k = 0 after expiry |
| R4.3 | redis | aof-always | PASS | TTL r43:k = -2; PTTL r43:k = -2 (expected -2 for both) |
| R4.3 | redis | aof-always | PASS | EVAL redis.call('GET') on r43:k returned None |
| R4.3 | redis | aof-always | PASS | GET r43:k = None; GET r43:bulk:0 = None |
| R4.4 | redis | aof-always | PASS | 10/10 keys absent on server TIME; first-absent minus (accept + 1000 ms): min 0.5, median 2.7, max 12.2 ms; absent before accept + 1000 ms: 0; early-expiry resolution is the poll cadence (median 12.53 ms) |
| R4.5 | redis | aof-always | INFO | SELECT 0 -> 'OK' |
| R4.5 | redis | aof-always | INFO | SELECT 1 -> 'OK' |
| R4.5 | redis | aof-always | INFO | SELECT 15 -> 'OK' |
| R4.5 | redis | aof-always | PASS | SELECT 1 accepted; after SET in db1 and SET in db0, db0 GET=b'db0' and db1 GET=b'db1'; isolated=True |
| R4.6 | redis | aof-always | INFO | app ACL WHOAMI -> 'app' |
| R4.6 | redis | aof-always | LIMIT | CONFIG GET appendfsync denied to app: NOPERM User app has no permissions to run the 'config\|get' command |
| R4.6 | redis | aof-always | LIMIT | CONFIG GET maxmemory-policy denied to app: NOPERM User app has no permissions to run the 'config\|get' command |
| R4.6 | redis | aof-always | LIMIT | INFO persistence denied to app: NOPERM User app has no permissions to run the 'info' command |
| R4.6 | redis | aof-always | LIMIT | INFO memory denied to app: NOPERM User app has no permissions to run the 'info' command |
| R4.6 | redis | aof-always | INFO | OBJECT ENCODING r46:k for app -> 'embstr' |
| R4.6 | redis | aof-always | LIMIT | DEBUG denied to app: ERR DEBUG command not allowed. If the enable-debug-command option is set to "local", you can run it from a local connection, otherwise you need to set this option in the configuration file, and then restart the server. |
| R4.6 | redis | aof-always | PASS | app SET r46:app-write then WAITAOF 1 0 5000 on the same connection returned [1, 0] (numlocal>=1: local AOF fsync confirmed without CONFIG access) |
| R4.6 | redis | aof-always | INFO | control: fresh app connection with no write, WAITAOF 1 0 1000 -> [1, 0] (not evidence of durability: no write offset to wait for) |
| R4.9 | redis | aof-always | INFO | no-appendfsync-on-rewrite default='no'; an admin can set it to 'yes' at runtime, so the gate must read it, not assume it |
| R4.10-cost | redis | aof-always | INFO | median publication 0.571 ms; publication + same-connection WAITAOF 1 0 pipelined 0.588 ms (appendfsync always, 300 each) |
| R4.10-rewrite | redis | aof-always | PASS | no-appendfsync-on-rewrite yes during BGREWRITEAOF: publication acknowledged=True (version 601), WAITAOF 1 0 200 -> [0, 0] (rewrite still running=True); after the rewrite WAITAOF -> [1, 0]. A CONFIG check made at connect time would have accepted this acknowledgement |
| R4.7 | redis | aof-always | PASS | WAITAOF 1 0 2500 -> [1, 0] (numlocal, numreplicas) after 0 ms |
| R4.7 | redis | aof-everysec | PASS | WAITAOF 1 0 2500 -> [1, 0] (numlocal, numreplicas) after 369 ms |
| R4.7 | redis | volatile | PASS | WAITAOF 1 0 2500 -> error 'ERR WAITAOF cannot be used when numlocal is set but appendonly is disabled.' |
| R4.1 | valkey | aof-always | PASS | EVAL with TIME then SET then return succeeded; SET value matches script TIME=True; script TIME minus client clock midpoint -0.7 ms (EVAL round trip 1.7 ms); TIME outside script minus script TIME +1.8 ms |
| R4.2 | valkey | aof-always | PASS | tokens A=1 B=2 A=3; takeover 0 ms after A's last expiry (29 acquire attempts); stale renew=0, stale publish=0, stale holder after loss renew=0, publish=0; checks failed: none |
| R4.8 | valkey | aof-always | PASS | shared A/B granted at gen 0; excl refused with shared present; releases -> gen 2; excl granted, shared/excl refused while held; excl granted 4 ms after shared lease expiry (gen 4); checks failed: none |
| R4.3 | valkey | aof-always | PASS | DBSIZE immediately after 50 persistent SETs = 50; converged to 50 after 0.1 ms |
| R4.3 | valkey | aof-always | LIMIT | DBSIZE = 252 before expiry (live 252) and 251 after expiry (live 50); stale-by-expiry keys counted: 201 |
| R4.3 | valkey | aof-always | LIMIT | INFO keyspace db0 = keys=251,expires=201,avg_ttl=226 (live expected 50 after expiry; counter matched live count before expiry=True) |
| R4.3 | valkey | aof-always | PASS | KEYS r43:* returned 0 expired names and 50/50 live persistent keys (value reads not performed) |
| R4.3 | valkey | aof-always | PASS | SCAN MATCH r43:* returned 0 expired names and 50/50 live persistent keys over full cursor walk |
| R4.3 | valkey | aof-always | PASS | EXISTS r43:k = 0 after expiry |
| R4.3 | valkey | aof-always | PASS | TTL r43:k = -2; PTTL r43:k = -2 (expected -2 for both) |
| R4.3 | valkey | aof-always | PASS | EVAL redis.call('GET') on r43:k returned None |
| R4.3 | valkey | aof-always | PASS | GET r43:k = None; GET r43:bulk:0 = None |
| R4.4 | valkey | aof-always | PASS | 10/10 keys absent on server TIME; first-absent minus (accept + 1000 ms): min 2.3, median 6.7, max 11.5 ms; absent before accept + 1000 ms: 0; early-expiry resolution is the poll cadence (median 12.45 ms) |
| R4.5 | valkey | aof-always | INFO | SELECT 0 -> 'OK' |
| R4.5 | valkey | aof-always | INFO | SELECT 1 -> 'OK' |
| R4.5 | valkey | aof-always | INFO | SELECT 15 -> 'OK' |
| R4.5 | valkey | aof-always | PASS | SELECT 1 accepted; after SET in db1 and SET in db0, db0 GET=b'db0' and db1 GET=b'db1'; isolated=True |
| R4.6 | valkey | aof-always | INFO | app ACL WHOAMI -> 'app' |
| R4.6 | valkey | aof-always | LIMIT | CONFIG GET appendfsync denied to app: NOPERM User app has no permissions to run the 'config\|get' command |
| R4.6 | valkey | aof-always | LIMIT | CONFIG GET maxmemory-policy denied to app: NOPERM User app has no permissions to run the 'config\|get' command |
| R4.6 | valkey | aof-always | LIMIT | INFO persistence denied to app: NOPERM User app has no permissions to run the 'info' command |
| R4.6 | valkey | aof-always | LIMIT | INFO memory denied to app: NOPERM User app has no permissions to run the 'info' command |
| R4.6 | valkey | aof-always | INFO | OBJECT ENCODING r46:k for app -> 'embstr' |
| R4.6 | valkey | aof-always | LIMIT | DEBUG denied to app: ERR DEBUG command not allowed. If the enable-debug-command option is set to "local", you can run it from a local connection, otherwise you need to set this option in the configuration file, and then restart the server. |
| R4.6 | valkey | aof-always | PASS | app SET r46:app-write then WAITAOF 1 0 5000 on the same connection returned [1, 0] (numlocal>=1: local AOF fsync confirmed without CONFIG access) |
| R4.6 | valkey | aof-always | INFO | control: fresh app connection with no write, WAITAOF 1 0 1000 -> [1, 0] (not evidence of durability: no write offset to wait for) |
| R4.9 | valkey | aof-always | INFO | no-appendfsync-on-rewrite default='no'; an admin can set it to 'yes' at runtime, so the gate must read it, not assume it |
| R4.10-cost | valkey | aof-always | INFO | median publication 0.546 ms; publication + same-connection WAITAOF 1 0 pipelined 0.551 ms (appendfsync always, 300 each) |
| R4.10-rewrite | valkey | aof-always | PASS | no-appendfsync-on-rewrite yes during BGREWRITEAOF: publication acknowledged=True (version 601), WAITAOF 1 0 200 -> [0, 0] (rewrite still running=True); after the rewrite WAITAOF -> [1, 0]. A CONFIG check made at connect time would have accepted this acknowledgement |
| R4.7 | valkey | aof-always | PASS | WAITAOF 1 0 2500 -> [1, 0] (numlocal, numreplicas) after 0 ms |
| R4.7 | valkey | aof-everysec | PASS | WAITAOF 1 0 2500 -> [1, 0] (numlocal, numreplicas) after 0 ms |
| R4.7 | valkey | volatile | PASS | WAITAOF 1 0 2500 -> error 'ERR WAITAOF cannot be used when numlocal is set but appendonly is disabled.' |
| R0 pinned-server-boot | kvrocks | sync | PASS | version 2.12.1; binary SET/GET round-trip=True |
| R0 pinned-server-boot | kvrocks | nosync | PASS | version 2.12.1; binary SET/GET round-trip=True |
| R0 pinned-server-boot | kvrocks | sync-lowram | PASS | version 2.12.1; binary SET/GET round-trip=True |
| R0 pinned-server-boot | redis | aof-always | PASS | version 8.0.3; binary SET/GET round-trip=True |
| R0 pinned-server-boot | redis | aof-everysec | PASS | version 8.0.3; binary SET/GET round-trip=True |
| R0 pinned-server-boot | redis | volatile | PASS | version 8.0.3; binary SET/GET round-trip=True |
| R0 pinned-server-boot | valkey | aof-always | PASS | version 8.1.3; binary SET/GET round-trip=True |
| R0 pinned-server-boot | valkey | aof-everysec | PASS | version 8.1.3; binary SET/GET round-trip=True |
| R0 pinned-server-boot | valkey | volatile | PASS | version 8.1.3; binary SET/GET round-trip=True |
