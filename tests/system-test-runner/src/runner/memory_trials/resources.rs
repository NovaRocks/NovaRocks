// SPDX-License-Identifier: Apache-2.0
//! Preflight the simultaneously live fixture inputs, independent of the
//! logical query balances. Existing host work already reduces headroom.
use super::*;

fn bytes(text: &str, key: &str) -> Result<u64> {
    let line = text
        .lines()
        .find_map(|l| l.strip_prefix(key))
        .context("missing host memory field")?;
    let kb = line
        .trim()
        .strip_suffix(" kB")
        .context("invalid meminfo unit")?
        .parse::<u64>()?;
    kb.checked_mul(1024).context("invalid host memory size")
}

fn limit(available: u64, max: &str, current: &str) -> Result<u64> {
    if max.trim() == "max" {
        return Ok(available);
    }
    Ok(available.min(
        max.trim()
            .parse::<u64>()?
            .saturating_sub(current.trim().parse()?),
    ))
}

fn linux() -> Result<(u64, Value)> {
    let info = fs::read_to_string("/proc/meminfo")?;
    let host = bytes(&info, "MemAvailable:")?;
    let total = bytes(&info, "MemTotal:")?;
    let mut available = host;
    let groups = fs::read_to_string("/proc/self/cgroup")?;
    let relative = groups
        .lines()
        .find_map(|s| s.strip_prefix("0::/"))
        .context("cannot determine job memory headroom")?;
    let root = Path::new("/sys/fs/cgroup");
    let path = root.join(relative).canonicalize()?;
    ensure!(path.starts_with(root), "unresolved job memory hierarchy");
    let mut limits = vec![];
    for level in path.ancestors().take_while(|p| p.starts_with(root)) {
        let read = |key: &str| fs::read_to_string(level.join(key));
        if !level.join("memory.max").try_exists()? {
            ensure!(level == root, "missing job memory controller");
            continue;
        }
        let current = read("memory.current")?;
        for key in ["memory.max", "memory.high"] {
            let max = read(key)?;
            available = limit(available, &max, &current)?;
            limits.push(
                json!({"group":level,"controller":key,"limit":max.trim(),"current":current.trim()}),
            );
        }
    }
    let pressure = fs::read_to_string("/proc/pressure/memory")?;
    Ok((
        available,
        json!({"host_total":total,"host_available":host,"cgroups":limits,"pressure":pressure}),
    ))
}

fn output(tool: &str, args: &[&str]) -> Result<String> {
    let output = std::process::Command::new(tool).args(args).output()?;
    ensure!(output.status.success(), "failed to read {tool} host state");
    Ok(String::from_utf8(output.stdout)?)
}

fn mac() -> Result<(u64, Value)> {
    let pages = output("/usr/bin/vm_stat", &[])?;
    let count = |key: &str| -> Result<u64> {
        let raw = pages
            .lines()
            .find_map(|l| l.strip_prefix(key))
            .context("missing vm_stat reading")?;
        Ok(raw.trim().trim_end_matches('.').parse()?)
    };
    let page = output("/usr/sbin/sysctl", &["-n", "hw.pagesize"])?
        .trim()
        .parse::<u64>()?;
    let inactive = count("Pages inactive:")?;
    let available = count("Pages free:")?
        .checked_add(inactive)
        .and_then(|pages| pages.checked_mul(page))
        .context("host memory overflow")?;
    let level = output(
        "/usr/sbin/sysctl",
        &["-n", "kern.memorystatus_vm_pressure_level"],
    )?;
    ensure!(level.trim() == "1", "host memory pressure warning");
    Ok((
        available,
        json!({"host_available":available,"pressure":level.trim()}),
    ))
}

/// The original requests and retained query buffers are already live at
/// this point. Only the new extents and their metadata are still pending.
pub(crate) fn pending_pages(bytes: u64, copies: u64) -> Result<Value> {
    check(&[("pending physical pages and descriptors", bytes)], copies)
}

fn required(roles: &[(&str, u64)], copies: u64) -> Result<u64> {
    let one = roles
        .iter()
        .try_fold(0u64, |n, (_, v)| n.checked_add(*v))
        .context("memory trial budget overflow")?;
    one.checked_mul(copies).context("paired budget overflow")
}

fn check_headroom(required: u64, available: u64, readings: &Value) -> Result<()> {
    ensure!(
        available >= required,
        "memory trial needs at least {required} available bytes, found {available}: {readings}"
    );
    Ok(())
}

pub(crate) fn check(roles: &[(&str, u64)], copies: u64) -> Result<Value> {
    let required = required(roles, copies)?;
    let (available, readings) = match std::env::consts::OS {
        "linux" => linux()?,
        "macos" => mac()?,
        _ => bail!("cannot establish memory trial host capacity"),
    };
    let cpus = std::thread::available_parallelism().ok();
    let storage = output("/bin/df", &["-Pk", "."])?;
    check_headroom(required, available, &readings)?;
    Ok(json!({
        "budget_scope": "declared_inputs",
        "available": available, "copies": copies, "roles": roles,
        "required": required, "memory": readings, "storage": storage,
        "available_parallelism": cpus
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn pending_allocations_use_current_headroom_for_the_whole_pair() {
        let pages = [("pages", 8192), ("descriptors", 4096)];
        let one = required(&pages, 1).unwrap();
        let both = required(&pages, 2).unwrap();
        assert_eq!(both, 24576);
        check_headroom(one, both - 1, &Value::Null).unwrap();
        assert!(check_headroom(both, both - 1, &Value::Null).is_err());
        check_headroom(both, both, &Value::Null).unwrap();
        assert!(required(&[("pages", u64::MAX), ("descriptors", 1)], 1).is_err());
    }
    #[test]
    fn nested_job_limits_and_host_pressure_are_not_additive() {
        let available = bytes("MemAvailable:   1024 kB\n", "MemAvailable:").unwrap();
        assert_eq!(limit(available, "max", "400").unwrap(), available);
        assert_eq!(limit(available, "1000", "400").unwrap(), 600);
        assert_eq!(limit(600, "9000", "400").unwrap(), 600);
        assert_eq!(limit(600, "200", "400").unwrap(), 0);
        assert!(limit(600, "unknown", "400").is_err());
        assert!(bytes("MemAvailable: 1 B", "MemAvailable:").is_err());
    }
}
