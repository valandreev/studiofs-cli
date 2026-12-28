# Посібник користувача StudioFS

[English](../en/README.md) · [Про документацію](../README.md)

**Хочете почати якнайшвидше?** [Швидкий старт](quick-start.md) — увесь шлях від порожнього сервера до спільних дисків команди на одній сторінці.

## Знайомство зі StudioFS

- [01. Ласкаво просимо до StudioFS!](01-welcome-to-studiofs.md)
- [02. Як це все працює?](02-how-does-this-thing-work.md)
- [03. Можливості, обмеження та системні вимоги](03-capabilities-limits-and-requirements.md)
- [04. StudioFS та альтернативи: що обрати?](04-studiofs-vs-alternatives-which-tool-fits-your-workflow.md)

## Підготовка інфраструктури

- [05. Обираємо конфігурацію](05-choose-your-setup.md)
- [06. S3 — дім для ваших файлів](06-s3-a-home-for-your-files.md)
- [07. PostgreSQL — мозок, який пам’ятає, де лежать файли](07-postgresql-the-brain-behind-the-files.md)
- [08. Tailscale — приватний шлях до PostgreSQL](08-tailscale-netbird-a-private-path-to-postgresql.md)
- [09. Перевіряємо інфраструктуру](09-check-your-infrastructure.md)
- [33. Valkey: сервер метаданих без PostgreSQL](33-valkey-a-metadata-server-without-postgresql.md)

## Встановлення StudioFS

- [10. Встановлюємо StudioFS на Windows](10-install-studiofs-on-windows.md)
- [11. Встановлюємо StudioFS на macOS](11-install-studiofs-on-macos.md)
- [12. Встановлюємо StudioFS на Linux](12-install-studiofs-on-linux.md)

## Перший хмарний диск

- [13. Створюємо перший том — studiofs init](13-create-your-first-volume-studiofs-init.md)
- [14. Підключаємо том — studiofs mount](14-mount-your-volume-studiofs-mount.md)
- [15. Перші файли у хмарі](15-your-first-files-in-the-cloud.md)
- [16. Підключаємо другий комп’ютер — studiofs discover](16-connect-a-second-computer-studiofs-discover.md)
- [17. Безпечне відключення — studiofs umount](17-unplug-safely-studiofs-umount.md)

## Щоденна робота

- [18. Для чого підходить StudioFS і де варто бути обережними](18-studiofs-workloads.md)
- [19. Синхронізація, поганий Wi-Fi та інші несподіванки](19-sync-bad-wi-fi-and-other-surprises.md)
- [20. Кеш: чому хмара використовує мій SSD?](20-cache-why-is-the-cloud-using-my-ssd.md)
- [Як тримати активні проєкти на гарячому рівні RustFS](rustfs-tiering.md)
- [21. Двоє людей, один файл: співпраця та конфлікти](21-two-people-one-file-collaboration-and-conflicts.md)
- [22. Налаштування, стан та активність](22-settings-status-and-activity.md)
- [31. Локальний scratch-шар та `.studiofsignore`](31-scratch-layer-and-studiofsignore.md)
- [34. Пошук кадрів і файлів на підключеному томі](34-find.md)

## Безпека та обслуговування

- [23. Видалення файлів: чарівного кошика немає](23-deleting-files-there-is-no-magic-trash-can.md)
- [24. Знімки: машина часу для вашого тому](24-snapshots-a-time-machine-for-your-volume.md)
- [Дзеркало опублікованих файлів, локальні сховища, SMB у Linux і відновлення без StudioFS](https://github.com/valandreev/studiofs-cli/blob/main/docs/backup.uk.md)
- [25. Перенесення метаданих StudioFS на новий сервер PostgreSQL](25-migrating-studiofs-metadata-to-new-postgresql-server.md)
- [26. Облікові дані, шифрування та доступ](26-credentials-encryption-and-access.md)
- [27. Обслуговування та видалення тому](27-maintenance-and-removing-a-volume.md)
- [32. Оновлення та сумісність версій](32-upgrades-and-version-compatibility.md)

## Допомога та довідка

- [28. Усунення несправностей: коли кіт перестає муркотіти](28-troubleshooting-when-the-cat-stops-purring.md)
- [29. Журнали, діагностика та звернення по допомогу](29-logs-diagnostics-and-asking-for-help.md)
- [30. Глосарій, шпаргалка команд і поширені запитання](30-glossary-command-cheat-sheet-and-faq.md)
