# 33. Valkey: сервер метаданих без PostgreSQL

Починаючи з 0.2.7, том може зберігати спільні метадані у **Valkey** замість PostgreSQL. Valkey — невеликий сервер, що тримає дані в пам’яті й розмовляє протоколом Redis. Файли, як і раніше, лежать у S3, а кожен комп’ютер працює зі своїм локальним кешем. Змінюється лише спільний «мозок» із [глави 07](07-postgresql-the-brain-behind-the-files.md).

PostgreSQL залишається варіантом за замовчуванням, і всі глави про PostgreSQL чинні. Читайте цю главу, лише якщо хочете запустити StudioFS без PostgreSQL.

## PostgreSQL чи Valkey?

| | PostgreSQL | Valkey |
|---|---|---|
| Статус | За замовчуванням, підтримується з 0.2.0 | Підтримується з 0.2.7, на Valkey 9.2.1 |
| Де зберігаються дані | На диску | В оперативній пам’яті; кожен запис також зберігається на диск |
| Що обмежує розмір тому | Диск | Оперативна пам’ять сервера |
| Малий VPS | Працює | Легший в обслуговуванні, але RAM обмежує кількість файлів у томі |
| Клієнти, старші за 0.2.7 | Можуть працювати з томом (0.2.5 і новіші) | Не можуть підключитися |

Обирайте Valkey, якщо не хочете обслуговувати PostgreSQL і том уміщується в пам’ять сервера. Орієнтир: у нашому тестовому наборі файлів Valkey витрачав близько 2,8 КіБ пам’яті на файл (див. розділ «Пам’ять і диск» нижче). Обирайте PostgreSQL, якщо том буде дуже великим або якщо з ним мають і далі працювати комп’ютери з 0.2.5 чи 0.2.6.

**Бекенд фіксується для кожного тому.** `studiofs init` записує його, і всі комп’ютери його дотримуються. Змінити бекенд налаштуваннями не можна. Єдиний підтримуваний спосіб перенести том між PostgreSQL і Valkey — офлайн-міграція з розділу [Перенесення тому між PostgreSQL і Valkey](#перенесення-тому-між-postgresql-і-valkey).

## Які сервери підтримуються

| Сервер | Статус |
|---|---|
| Valkey 9.2.1, один сервер | **Підтримується.** На ньому виконуються всі тести StudioFS для цього бекенду. |
| Інші Valkey 8.1.3 і новіші або Redis OSS 8.0.3 і новіші, один сервер | Сумісний: StudioFS дозволяє підключення, але тести 0.2.7 на ньому не запускаються. |
| Redis Cloud, Redis Cloud Flex та інші керовані сервіси | Не сертифіковано. |
| Sentinel, Cluster або проксі з перемиканням на репліки | Не підтримується. |
| Garnet, Kvrocks, Pika, EloqKV та інші Redis-подібні сервери | Відхиляються. |

Повні правила — у документі [Operating a Redis-compatible metadata server](../../redis-operations.md#supported-servers) (англійською).

## Що потрібно

- Linux-сервер із Docker Engine і Docker Compose, доступний з ваших комп’ютерів через приватну мережу, як-от [Tailscale чи NetBird](08-tailscale-netbird-a-private-path-to-postgresql.md).
- SSD із вільним місцем для файлів Valkey (див. розділ «Пам’ять і диск» нижче).
- Достатньо оперативної пам’яті. Це відправні точки, а не сертифікований мінімум:

| RAM сервера | Ліміт контейнера Valkey | Залишається системі та Docker | `maxmemory` |
|---|---|---|---|
| 1 ГіБ | 512–700 МіБ | 300–512 МіБ | `450mb` у контейнері на 700 МіБ (перевірена конфігурація); для 512 МіБ — пропорційно менше |
| 2 ГіБ | близько 1,5 ГіБ | близько 512 МіБ | нижче ліміту з тим самим запасом, наприклад `1200mb` у контейнері на 1536 МіБ (на повному обсязі не перевірено) |

Ніколи не віддавайте Valkey всю пам’ять сервера. Системі та Docker потрібна своя частка, а Valkey потрібен запас понад `maxmemory`, коли він переписує свої файли.

- S3-сховище, підготовлене як у [главі 06](06-s3-a-home-for-your-files.md).

## Крок 1. Каталог і TLS-сертифікати

Valkey передає мережею ваші метадані й ключі тому, тому використовуйте TLS. На сервері:

```bash
mkdir -p ~/studiofs-valkey/{tls,data}
cd ~/studiofs-valkey/tls

# Власний невеликий центр сертифікації (CA).
openssl req -x509 -new -nodes -newkey rsa:2048 -days 3650 \
  -keyout ca.key -out ca.crt -subj "/CN=studiofs-valkey-ca"

# Сертифікат сервера. У subjectAltName вкажіть ім’я чи адресу, за якою підключатимуться комп’ютери.
openssl req -new -nodes -newkey rsa:2048 \
  -keyout valkey.key -out valkey.csr -subj "/CN=valkey.example.internal"
printf "subjectAltName=DNS:valkey.example.internal,IP:100.64.0.10\nextendedKeyUsage=serverAuth\n" > ext.cnf
openssl x509 -req -in valkey.csr -CA ca.crt -CAkey ca.key -CAcreateserial \
  -days 825 -extfile ext.cnf -out valkey.crt

chmod 600 ca.key
chmod 644 ca.crt valkey.crt
sudo chown 999:999 valkey.key
sudo chmod 600 valkey.key
```

Замініть `valkey.example.internal` і `100.64.0.10` на приватне ім’я та адресу свого сервера. Ключ сервера `valkey.key` — секрет: UID 999 — це користувач `valkey` в офіційному образі, тож після цих команд його можуть читати лише Valkey і root. Не виносьте `ca.key` у мережу. Кожному комп’ютеру зі StudioFS знадобиться копія `ca.crt` — і більше нічого з цього каталогу.

## Крок 2. Конфігурація Valkey

Створіть `~/studiofs-valkey/valkey.conf`:

```text
# Лише TLS: звичайний порт закрито.
port 0
tls-port 6380
tls-cert-file /tls/valkey.crt
tls-key-file /tls/valkey.key
tls-ca-cert-file /tls/ca.crt
tls-auth-clients no

# Користувачі — з ACL-файлу.
aclfile /usr/local/etc/valkey/users.acl

# Кожен підтверджений запис спершу зберігається на диск. Інші значення StudioFS відхиляє.
appendonly yes
appendfsync always
no-appendfsync-on-rewrite no
auto-aof-rewrite-percentage 100
auto-aof-rewrite-min-size 64mb
dir /data

# Коли пам’ять закінчується, відхиляти записи, а не видаляти метадані.
maxmemory 450mb
maxmemory-policy noeviction
```

Для профілю 2 ГіБ збільште `maxmemory` разом із лімітом контейнера (наприклад, `1200mb` при `1536m`). Не змінюйте `appendfsync` і `maxmemory-policy`: StudioFS відмовляється записувати на сервер з `appendfsync everysec` або з будь-якою політикою витіснення.

## Крок 3. Користувачі

Створіть `~/studiofs-valkey/users.acl` із двома користувачами: `admin` для вас і `studiofs` для комп’ютерів зі StudioFS.

```text
user default off
user admin on >ADMIN-PASSWORD ~* &* +@all
user studiofs on >CLIENT-PASSWORD resetkeys ~sfs:v1:* ~studiofs:durability-anchor resetchannels &sfs:v1:* -@all +@read +@write +@scripting +@pubsub +@connection +@fast -@dangerous +info +config|get +waitaof +time -function|flush -function|delete -function|restore -script|flush
```

Замініть обидва паролі довгими випадковими рядками, наприклад з `openssl rand -hex 24`. Користувач `studiofs`:

- має доступ лише до ключів і каналів сповіщень StudioFS;
- не може виконувати серверні чи адміністративні команди: `-@dangerous` забирає `FLUSHALL`, `FLUSHDB`, `SWAPDB`, `KEYS`, `MIGRATE`, `RESTORE`, `CLIENT KILL`, `CONFIG SET` та решту цієї категорії, а останні правила забирають `FUNCTION FLUSH`, `DELETE`, `RESTORE` і `SCRIPT FLUSH`;
- може читати налаштування, які StudioFS мусить перевірити (`INFO` і `CONFIG GET`): їх повернено після `-@dangerous`. Без `INFO` StudioFS відмовляється підключатися, бо не може перевірити сервер.

Для звичайної роботи користувач `studiofs` усе одно змінює й видаляє ключі StudioFS. Хто знає його пароль, може пошкодити всі томи на цьому сервері, тож бережіть пароль так само, як ключі S3.

Valkey читає цей файл як UID 999, а у файлі є паролі. Захистіть його:

```bash
sudo chown 999:999 ~/studiofs-valkey/users.acl
sudo chmod 600 ~/studiofs-valkey/users.acl
```

Надалі редагуйте його через `sudo`.

## Крок 4. Запуск Valkey

Створіть `~/studiofs-valkey/compose.yaml`:

```yaml
services:
  valkey:
    image: valkey/valkey:9.2.1@sha256:1b0f8bddc9e92cfb06880738844dcfab84133c7b6a4825f5379cfcd7b8d53c70
    container_name: studiofs-valkey
    restart: unless-stopped
    command: ["valkey-server", "/usr/local/etc/valkey/valkey.conf"]
    mem_limit: 700m
    memswap_limit: 700m
    ports:
      - "100.64.0.10:6380:6380"
    volumes:
      - ./valkey.conf:/usr/local/etc/valkey/valkey.conf:ro
      - ./users.acl:/usr/local/etc/valkey/users.acl:ro
      - ./tls:/tls:ro
      - ./data:/data
```

- Образ закріплено за дайджестом, тож ви отримуєте саме той Valkey, на якому тестується StudioFS.
- `mem_limit` — ліміт контейнера з таблиці. Для профілю 2 ГіБ вкажіть `1536m` в обох полях.
- `memswap_limit`, рівний `mem_limit`, вимикає swap для Valkey.
- Порт опубліковано лише на приватній адресі, ніколи на `0.0.0.0`.

Запустіть і перевірте журнал:

```bash
cd ~/studiofs-valkey
docker compose up -d
docker compose logs valkey | tail -3
```

Останній рядок має закінчуватися на `Ready to accept connections tls`.

Перевірте, що користувач `studiofs` не може очистити сервер. `ACL DRYRUN` лише перевіряє право й не виконує команду. Введіть пароль адміністратора, коли його запитають:

```bash
docker exec -it studiofs-valkey valkey-cli --tls -p 6380 --cacert /tls/ca.crt \
  --user admin --askpass ACL DRYRUN studiofs FLUSHALL
```

Відповідь має бути `User studiofs has no permissions to run the 'flushall' command`. Повторіть із `FLUSHDB`.

## Крок 5. Закриваємо фаєрвол

Дозвольте порт 6380 лише з приватної мережі. Наприклад, з `ufw` і Tailscale:

```bash
sudo ufw allow in on tailscale0 to any port 6380 proto tcp
sudo ufw deny 6380/tcp
```

Docker може обходити `ufw` для опублікованих портів, тому на кроці 4 порт прив’язано до приватної адреси. Перевірте з комп’ютера поза приватною мережею, що порт 6380 закритий.

## Крок 6. Створюємо том на першому комп’ютері

Скопіюйте `ca.crt` на перший комп’ютер, наприклад у `~/.studiofs/valkey-ca.crt`. URL підключення має такий вигляд:

```text
rediss://studiofs:<CLIENT-PASSWORD>@<server>:6380/0?tls_ca_file=<шлях до ca.crt>
```

`rediss://` (з двома `s`) означає TLS. Спецсимволи в паролі та пробіли в шляху треба percent-кодувати (пробіл — `%20`). У Windows пишіть шлях із прямими скісними рисками, наприклад `C:/Users/me/valkey-ca.crt`.

Створіть том:

```bash
studiofs init projectfs \
  --endpoint https://s3.example.com --bucket studio-files \
  --access-key <S3-ACCESS-KEY> --secret-key <S3-SECRET-KEY> \
  --meta "rediss://studiofs:<CLIENT-PASSWORD>@valkey.example.internal:6380/0?tls_ca_file=/home/me/.studiofs/valkey-ca.crt"
```

У результаті буде вказано бекенд:

```text
✓ Volume 'projectfs' initialized
  ...
  Metadata backend: Redis
  Volume ID: 1
```

Перед підключенням диска перевірте сервер:

```bash
studiofs compatibility projectfs
```

Перша частина звіту має виглядати так:

```text
Redis server
  Server:           Valkey 9.2.1
  AOF:              enabled, appendfsync always
  maxmemory-policy: noeviction
  Memory:           2.2MiB used / 450.0MiB max
  Admission:        read-write
```

Далі підключіть том, як у [главі 14](14-mount-your-volume-studiofs-mount.md).

## Крок 7. Підключаємо другий комп’ютер

На другому комп’ютері встановіть StudioFS 0.2.7 або новіший, скопіюйте той самий `ca.crt` і виконайте `discover` з тим самим URL (шлях до CA — для цього комп’ютера):

```bash
studiofs discover projectfs \
  --meta "rediss://studiofs:<CLIENT-PASSWORD>@valkey.example.internal:6380/0?tls_ca_file=/home/me/.studiofs/valkey-ca.crt"
studiofs mount projectfs /mnt/studio/projectfs
```

Файли з першого комп’ютера з’являться, щойно він їх вивантажить і опублікує, як у [главі 16](16-connect-a-second-computer-studiofs-discover.md). Valkey сповіщає інші комп’ютери про кожну опубліковану зміну, а вони ще й самі перевіряють зміни, тож пропущене сповіщення лише затримує зміну.

## Щоденні команди

Команди з інших глав працюють на томі з Valkey так само:

```bash
studiofs status projectfs                 # лише локально, до Valkey не звертається
studiofs compatibility projectfs          # додає перевірку «Redis server»
studiofs snapshot projectfs create
studiofs snapshot projectfs list
studiofs trash-days projectfs 7
studiofs quota projectfs
studiofs janitor projectfs --dry-run      # коли том на цьому комп’ютері відключено
```

## Пам’ять і диск

**Пам’ять.** Valkey тримає всі метадані в RAM. У нашому пілотному тесті 48 000 файлів зайняли близько 130 МіБ пам’яті Valkey, тобто приблизно 2,8 КіБ на файл. У вас набір файлів буде іншим. Стежте за рядком `Memory` у `studiofs compatibility`. Коли `used` наближається до `max`, Valkey відхиляє нові записи метаданих (`OOM`): диски перестають публікувати зміни, але нічого не видаляється. Перейдіть на більший сервер до цього моменту.

**Диск.** Valkey записує кожну зміну у свій журнал (AOF) у `data/` і час від часу переписує цей файл. Під час переписування старий і новий файли існують одночасно. Тримайте на SSD вільне місце щонайменше **втричі більше за поточний розмір `data/`**: удвічі — для переписування і ще раз — для резервної копії. У пілотному тесті `data/` сягав 248 МіБ при AOF 169 МіБ. Використовуйте SSD: з `appendfsync always` кожен запис метаданих чекає на диск.

## Резервні копії

Резервна копія — це копія файлів Valkey **разом** з усіма об’єктами S3, на які вони посилаються. Точні кроки, зокрема як зупинити видалення файлів на час копіювання, описано в розділі [Backup and restore](../../redis-operations.md#backup-and-restore) (англійською). Виконайте їх, перш ніж покладатися на том, і хоча б раз перевірте відновлення.

## Перенесення тому між PostgreSQL і Valkey

`studiofs dump` і `studiofs load` переносять метадані тому в будь-якому напрямку. Файли в S3 залишаються на місці. Це офлайн-перенесення: заплануйте технічне вікно.

1. **Зупиніть усе.** Відключіть том на всіх комп’ютерах. Зупиніть Janitor і заплановані завдання. Доступ до старого сервера залишається лише у вас.
2. **Експорт.**

   ```bash
   studiofs dump projectfs --path-to-dump ./projectfs-dump.json
   ```

   Якщо в томі є знімки, `dump` відмовить, бо знімки не переносяться. Спершу видаліть їх або додайте `--allow-snapshots`. З `--allow-snapshots` тримайте Janitor на **новому** сервері зупиненим, доки знімки старого сервера мають лишатися читабельними. Новий сервер їх не бачить і видалив би потрібні їм об’єкти S3.
3. **Закрийте старий сервер назавжди.** Зупиніть його або заблокуйте фаєрволом і відкличте паролі. Обидва сервери вказують на ті самі файли в S3: будь-який запис, очищення чи адміністративна команда на старому томі може пошкодити новий.
4. **Імпорт на новий сервер.** Схема URL визначає бекенд:

   ```bash
   studiofs load --path-to-dump ./projectfs-dump.json --meta "rediss://studiofs:<CLIENT-PASSWORD>@valkey.example.internal:6380/0?tls_ca_file=/home/me/.studiofs/valkey-ca.crt"
   # або, щоб повернутися:
   studiofs load --path-to-dump ./projectfs-dump.json --meta "postgresql://studiofs:<PASSWORD>@db.example.internal:5432/studiofs"
   ```

   Завантажуйте на порожній сервер. Сервер Valkey, який уже містить цей том (його ім’я, UUID або знімки), відхилить завантаження.
5. **Перепідключіть кожен комп’ютер.**

   ```bash
   studiofs destroy projectfs --local
   studiofs discover projectfs --meta "<URL нового сервера>"
   ```

6. Підключіть том на одному комп’ютері, відкрийте кілька файлів і лише після цього пускайте всіх інших.

**Ніколи** не видаляйте старий том повним `studiofs destroy`: він видаляє файли в S3, якими користується новий том. `destroy --local` прибирає лише копію на цьому комп’ютері.

**З 0.2.5 або 0.2.6.** Том у PostgreSQL, записаний 0.2.5 чи 0.2.6, можна перенести одразу у Valkey. Створіть дамп старою версією (версія дампу 5), потім встановіть 0.2.7 скрізь і продовжуйте з кроку 3 командою `load` з 0.2.7. Дамп зберігає ім’я тому, UUID, розташування в S3 і шифрування.

Поводьтеся з файлом дампу як з паролем: він містить налаштування тому й ключі доступу до S3.

## Оновлення, змішані версії й повернення

Для Valkey потрібна версія 0.2.7 або новіша на кожному комп’ютері. Версії 0.2.5 і 0.2.6 відхиляють адреси `redis://` і `rediss://`. З PostgreSQL можна перейти на 0.3.0 з 0.2.5 або новішої версії.

У 0.3.0 перевірте `studiofs compatibility projectfs` і `studiofs mupdate projectfs --dry-run`. Поетапне оновлення та відкат програми до 0.2.8 зі збереженням префікса Valkey описано в [розділі 32](32-upgrades-and-version-compatibility.md). Щоб повернутися до PostgreSQL, виконайте описане вище перенесення у зворотному напрямку.

## Коли щось пішло не так

| Що ви бачите | Що це означає | Що робити |
|---|---|---|
| `Admission: refused; appendfsync is everysec` | Під час збою Valkey може втратити підтверджені зміни | Встановіть `appendfsync always` і перезапустіть Valkey |
| `Admission: refused; maxmemory-policy is ...` | Valkey може видаляти метадані, щоб звільнити пам’ять | Встановіть `maxmemory-policy noeviction` |
| `Admission: refused; cannot identify server: grant INFO to the ACL user` | ACL-користувач не може читати `INFO` | Додайте користувачеві `studiofs` права `+info` (і `+config\|get`) |
| `durability anchor write failed: grant the pool user write access to the anchor key` | ACL-користувач не може записати `studiofs:durability-anchor` | Додайте `~studiofs:durability-anchor` до ключів користувача |
| `... layout installation or upgrade is already in progress` одразу після невдалого `init` | Невдала спроба ще тримає коротку оренду | Зачекайте хвилину й повторіть ту саму команду |
| `unsupported metadata URL scheme 'rediss'` | На цьому комп’ютері StudioFS старіший за 0.2.7 | Оновіть його |
| `tls_ca_file is missing, unreadable, or holds no valid PEM certificate` | Неправильний шлях до CA | Перевірте шлях в URL на цьому комп’ютері |
| Диски перестали публікувати зміни; у журналі Valkey `OOM` | Valkey досяг `maxmemory` | Дайте Valkey більше пам’яті або перейдіть на більший сервер |
| Valkey недоступний | Диски працюють з локальних метаданих, але інші комп’ютери не бачать ваших змін | Відновіть Valkey; диски наздоженуть самі |

Докладніше, зокрема що зібрати для звернення в підтримку, — у розділі [Troubleshooting and support](../../redis-operations.md#troubleshooting-and-support) (англійською).

---

[Зміст](README.md) · [English](../en/33-valkey-a-metadata-server-without-postgresql.md) · [← Попередня](32-upgrades-and-version-compatibility.md)
