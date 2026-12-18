// Shared with a disposable checkout of the tagged updater. The caller supplies
// transition_target so the tagged updater keeps its original selection code.
#[test]
#[ignore = "requires disposable source build and both packaged release variants"]
fn linux_release_transition() -> Result<()> {
    use std::process::Command;
    let assets = std::path::PathBuf::from(std::env::var("TRANSITION_ASSETS")?);
    let original = std::path::PathBuf::from(std::env::var("TRANSITION_ORIGINAL")?);
    let version = Version::parse(&std::env::var("TRANSITION_VERSION")?)?;
    let abi = std::env::var("TRANSITION_ABI")?;
    let tagged = env!("CARGO_PKG_VERSION") == "0.3.0";
    let dir = studiofs_test_support::workspace_target_tempdir("upgrade-transition-");
    let exe = dir.path().join("studiofs");
    fs::copy(&original, &exe)?;
    let launch = || {
        Command::new(&exe)
            .arg("--version")
            .env("LD_BIND_NOW", "1")
            .output()
    };
    let initial = launch()?;
    assert!(initial.status.success());
    let expected = if tagged {
        "0.3.0".to_string()
    } else {
        version.to_string()
    };
    assert_eq!(
        String::from_utf8(initial.stdout)?.trim(),
        format!("studiofs {expected}")
    );
    let target = transition_target(&exe)?;
    let stem = format!("studiofs-{version}-{}-linux-gnu", std::env::consts::ARCH);
    let legacy = format!("{stem}.tar.gz");
    let modern = format!("{stem}-fuse4.tar.gz");
    let release = serde_json::to_vec(&[json!({
        "tag_name":format!("v{version}"), "draft":false, "prerelease":false,
        "assets":[{"name":legacy},{"name":format!("{legacy}.sha256")},
                  {"name":modern},{"name":format!("{modern}.sha256")}]
    })])?;
    let selected = if tagged || abi == "3" { legacy } else { modern };
    let update_fixture = |directory: &Path, damage: bool| {
        update_with_image(
            // Replay the same candidate as a newer release to test the new
            // selector independently of whether a later tag exists.
            &Version::new(0, 3, 0),
            &target,
            false,
            &exe,
            |_| true,
            |url, _| {
                if url.starts_with("https://api.github.com/") {
                    return Ok(release.clone());
                }
                let name = url.rsplit('/').next().unwrap();
                println!("tagged={tagged} host ABI {abi} fetched {name}");
                assert!(name == selected || name == format!("{selected}.sha256"));
                let mut bytes = fs::read(directory.join(name))?;
                if damage && name == selected {
                    bytes[0] ^= 1;
                }
                Ok(bytes)
            },
        )
    };
    assert!(update_fixture(&assets, true).is_err());
    assert_eq!(fs::read(&original)?, fs::read(&exe)?);
    assert!(launch()?.status.success());
    if !tagged {
        let negative = std::path::PathBuf::from(std::env::var("TRANSITION_NEGATIVE")?);
        let before = Sha256::digest(fs::read(&exe)?);
        let error = update_fixture(&negative, false).unwrap_err();
        assert!(
            error.to_string().contains("Wrong libfuse3 ABI"),
            "{error:#}"
        );
        assert_eq!(before, Sha256::digest(fs::read(&exe)?));
        let retained = launch()?;
        assert!(retained.status.success());
        assert_eq!(retained.stdout, format!("studiofs {expected}\n").as_bytes());
    }
    update_fixture(&assets, false)?;
    let after = launch()?;
    println!(
        "installed {}, status {}, stdout {}, stderr {}",
        hex::encode(Sha256::digest(fs::read(&exe)?)),
        after.status,
        String::from_utf8_lossy(&after.stdout),
        String::from_utf8_lossy(&after.stderr)
    );
    if tagged && abi == "4" {
        assert!(!after.status.success());
        assert!(String::from_utf8_lossy(&after.stderr).contains("libfuse3.so.3"));
    } else {
        assert!(after.status.success());
        assert_eq!(
            String::from_utf8(after.stdout)?.trim(),
            format!("studiofs {version}")
        );
        assert_eq!(
            fs::read(std::env::var("TRANSITION_CANDIDATE")?)?,
            fs::read(exe)?
        );
    }
    Ok(())
}
