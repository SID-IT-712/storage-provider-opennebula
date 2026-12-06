#!/usr/bin/env python3
"""Fail when an OSV-Scanner JSON report holds a FIXABLE vulnerability of HIGH or CRITICAL severity.

usage: osv_gate.py <osv-report.json> [--min-score 7.0]

Per scanner group (aliases of one advisory): severity = its `max_severity` CVSS score
(>= 7.0 is HIGH, >= 9.0 CRITICAL); fixable = some member advisory has an ECOSYSTEM/SEMVER
`fixed` event for that package. Exit 0 = pass, 1 = gate failed, 4 = usage/unreadable report.
Unscored or unfixable findings are listed as notices and never fail the job.
"""
import json
import sys


def fixed_versions(vulns, ids, pkg_name):
    fixes = set()
    for v in vulns:
        if v.get("id") not in ids and not set(v.get("aliases", [])) & ids:
            continue
        for a in v.get("affected", []):
            if a.get("package", {}).get("name") != pkg_name:
                continue
            for r in a.get("ranges", []):
                if r.get("type") == "GIT":
                    continue
                for ev in r.get("events", []):
                    if "fixed" in ev:
                        fixes.add(ev["fixed"])
    return sorted(fixes)


def labels(vulns, ids):
    out = set()
    for v in vulns:
        if v.get("id") in ids or set(v.get("aliases", [])) & ids:
            lab = (v.get("database_specific") or {}).get("severity")
            if isinstance(lab, str) and lab.strip():
                out.add(lab.strip().upper())
    return out


def evaluate(report, min_score=7.0):
    failing, other = [], []
    for res in report.get("results", []):
        for p in res.get("packages", []):
            pkg = p.get("package", {})
            vulns = p.get("vulnerabilities", [])
            for g in p.get("groups", []):
                ids = set(g.get("ids", []))
                try:
                    score = float(g.get("max_severity", ""))
                except ValueError:
                    score = None
                fixes = fixed_versions(vulns, ids, pkg.get("name"))
                labs = labels(vulns, ids)
                row = {
                    "package": "%s@%s" % (pkg.get("name"), pkg.get("version")),
                    "ids": sorted(ids), "score": score, "fixed_in": fixes,
                    "labels": sorted(labs),
                    "source": res.get("source", {}).get("path", ""),
                    "reason": "",
                }
                if not fixes:
                    row["reason"] = "no fix yet"
                    other.append(row)
                elif score is not None:
                    if score >= min_score:
                        failing.append(row)
                    else:
                        row["reason"] = "below %.1f" % min_score
                        other.append(row)
                elif labs & {"HIGH", "CRITICAL"}:
                    row["reason"] = "label " + "/".join(sorted(labs & {"HIGH", "CRITICAL"}))
                    failing.append(row)
                elif labs:
                    row["reason"] = "label %s, no score" % "/".join(sorted(labs))
                    other.append(row)
                else:
                    row["reason"] = "unscored, treated as unknown: fix it"
                    failing.append(row)
    return failing, other


def main(argv):
    min_score = 7.0
    args = []
    it = iter(argv)
    for a in it:
        if a == "--min-score":
            min_score = float(next(it))
        else:
            args.append(a)
    if len(args) != 1:
        print(__doc__, file=sys.stderr)
        return 4
    try:
        with open(args[0], encoding="utf-8") as f:
            report = json.load(f)
    except (OSError, ValueError) as e:
        print("::error::OSV report unreadable: %s" % e)
        return 4
    failing, other = evaluate(report, min_score)
    for r in other:
        print("::notice::%s %s (%s): not gating" % (r["package"], ",".join(r["ids"]), r["reason"]))
    for r in failing:
        sc = "CVSS %.1f" % r["score"] if r["score"] is not None else r["reason"]
        print("::error::%s %s %s, fixed in %s (%s)" % (
            r["package"], ",".join(r["ids"]), sc, ", ".join(r["fixed_in"]), r["source"]))
    print("OSV gate: %d fixable HIGH/CRITICAL, %d other finding(s)" % (len(failing), len(other)))
    return 1 if failing else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
