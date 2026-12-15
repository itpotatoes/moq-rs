"""I2 release interlock. The launcher and every participant share one lock.

The files keep the I1 interlock formats (i1.launch.Interlock and the Rust
wiring::interlock Binding), with I2 generation keys from the W1 expectations.
Readiness by B+18 s, one durable exclusive publication in [B+18.5, B+19] s,
observation by B+19.75 s and generation only after release and due time.
"""
import os
import time

from i1.common import decode, digest, encode, integer, now, require
from i1.launch import exclusive, immutable, load, sync
from i2 import plan, schema as c
from . import authority, decision

VERSION = "mv.i2.release.1"
GRANT = [16384]*4
PROXY = ("armed", "clock", "qualified", "recorder", "resource")
# RECORD 6 decision 1: every required native extension is acknowledged by
# publish_to - EXTEND_RESERVE_US. The reserve covers the acknowledgement
# recheck, the staged write and its fsync, the exclusive link and the
# directory fsync before publish_to.
EXTEND_RESERVE_US = 150_000
EXTEND_POLL_S = .002
EXTEND_KEYS = ["from_B", "ledger", "role", "run", "to_B"]
EXTENDED_KEYS = ["at", "ledger", "role", "run", "to_B"]


def atomic(path, raw, before_link=None):
    """A complete file under its final name, never replaced: a temporary file
    in the same directory, written and fsynced, hard-linked to `path` (no
    replacement), unlinked, then the directory fsynced."""
    tmp = path.parent/f".{path.name}.tmp"
    with tmp.open("xb") as f:
        f.write(raw)
        f.flush()
        os.fchmod(f.fileno(), 0o400)
        os.fsync(f.fileno())
    try:
        if before_link:
            before_link()
        os.link(tmp, path)
    finally:
        tmp.unlink()
    sync(path.parent)


def acknowledgement(path, sent):
    """The role's `<role>.extended` for the `<role>.extend` document `sent`:
    None while absent; its bytes when canonical {at, ledger, role, run, to_B}
    names the same role, run, to_B and ledger with an integer `at`; any other
    content refuses (interface §3.6, §7.3)."""
    try:
        raw = (path/(sent["role"]+".extended")).read_bytes()
    except FileNotFoundError:
        return None
    try:
        doc = decode(raw)
        ok = (encode(doc) == raw and type(doc) is dict and sorted(doc) == EXTENDED_KEYS
              and all(doc[k] == sent[k] for k in ("ledger", "role", "run", "to_B"))
              and type(doc["to_B"]) is int and type(doc["at"]) is int and doc["at"] >= 0)
    except (ValueError, TypeError):
        ok = False
    require(ok, "extension acknowledgement")
    return raw


def keys(slot, role):
    """Every applicable live generation for one role (§2.5 and §7.1)."""
    roles = plan.topology(slot)
    require(role in roles, "role")
    if role == "proxy":
        return PROXY
    out = {"clock", "recorder", "resource", "writer"}
    sub = slot.arm == c.Arm.SUB
    if (role == "relay" and slot.fixture != c.Fixture.PRESSURE) or (sub and role == "v0"):
        out.add("policy")
    # Session keys equal wiring::interlock's armed Binding keys ("upload" for the
    # source connection, "{v}/session" per viewer), so a Rust revocation names them.
    for b in plan.setup(slot).bindings:
        if role not in ("relay", "shared" if b.connection == 0 else f"v{b.viewer}"):
            continue
        if b.connection == 0:
            out.add("upload")
            if b.namespace_id is not None:
                out.add("namespace")
            out.update(f"up/{i}" for i in b.media_ids)
        else:
            v = b.viewer
            out.add(f"{v}/session")
            out.update(f"{v}/{i}" for i in b.media_ids)
            if b.report_id is not None:
                out.update((f"{v}/publish_ok", f"{v}/sink"))
    return tuple(sorted(out))


def qualified(raw):
    """The proxy's `qualified` generation for a W6 `mv.i2.handoff.2` document:
    its canonical SHA-256, first 8 bytes big-endian, as a nonzero 63-bit value.
    Same derivation as `i2_proxy/release.rs::qualified`."""
    from hashlib import sha256
    require(type(raw) is bytes and encode(decode(raw)) == raw, "canonical handoff")
    return (int.from_bytes(sha256(raw).digest()[:8], "big") >> 1) | 1


HANDOFF_KEYS = ["binding", "event", "outcome", "review", "service", "version"]
BINDING_KEYS = ["attempt", "deadline", "permission", "preflight", "previous", "protocol", "root", "start"]
EVENT_KEYS = ["evidence_sha256", "kind", "profile", "protocol_sha256", "stage", "status", "suite_try"]


def handoff_shape(raw, profile):
    """The complete W6 handoff of `profile`, as `i2_proxy/release.rs::qualified`
    accepts it (W8-FIXRS item 8): canonical bytes within 64 KiB, exact keys, a
    signed outcome and review, the eight binding keys, the Suite handoff event
    of that outcome and protocol, and the profile's exact service settings."""
    hexes = authority.HEX.fullmatch
    try:
        doc = decode(raw)
        b, e = doc["binding"], doc["event"]
        ok = (len(raw) <= 65536 and encode(doc) == raw and sorted(doc) == HANDOFF_KEYS
              and doc["version"] == "mv.i2.handoff.2" and type(doc["outcome"]) is str and hexes(doc["outcome"])
              and type(doc["review"]) is str and hexes(doc["review"])
              and type(b) is dict and sorted(b) == BINDING_KEYS and type(b["protocol"]) is str
              and hexes(b["protocol"]) and type(b["permission"]) is str and hexes(b["permission"])
              and type(b["attempt"]) is dict
              and type(e) is dict and sorted(e) == EVENT_KEYS and e["kind"] == "Suite"
              and e["status"] == "handoff" and e["stage"] is None and e["profile"] == str(profile)
              and e["evidence_sha256"] == doc["outcome"] and e["protocol_sha256"] == b["protocol"]
              and type(e["suite_try"]) is int and e["suite_try"] in (1, 2)
              and doc["service"] == next(x.as_dict() for x in c.SERVICES if x.profile == profile))
    except (ValueError, KeyError, TypeError, StopIteration):
        ok = False
    require(ok, "handoff profile")
    return doc


def sessions(slot, role):
    return sum(k == "upload" or k.endswith("/session") for k in keys(slot, role))


class Interlock:
    """Launcher side. A participant may use ready/revoke/observe/close_generator."""
    def __init__(self, ctx, manifest, deadlines, series_root, clock=now, handoff=None):
        require(type(ctx) is plan.Context and deadlines.t0 == ctx.timeline.t0_us
                and deadlines.B == ctx.launch_us, "release epoch")
        self.ctx, self.deadlines, self.clock = ctx, deadlines, clock
        self.series_root = series_root
        self.path = ctx.directory
        self.lock = self.path/"release.lock"
        self.release = self.path/"release.json"
        self.staged = self.path/"release.staged"
        self.roles = tuple(plan.topology(ctx.slot))
        require(type(manifest) is str and authority.HEX.fullmatch(manifest), "manifest digest")
        # The manifest digest binds the slot. Participants verify every field.
        self.meta = dict(run=ctx.run, t0=deadlines.t0, manifest=manifest, version=VERSION)
        self.observed = {}
        # A proxy topology publishes only with the qualified W6 handoff of the
        # matching profile; the proxy's ready generation must name it.
        self.handoff, self.qualified = handoff, None
        if handoff is not None:
            require("proxy" in self.roles, "handoff profile")
            handoff_shape(handoff, ctx.slot.profile)
            self.qualified = qualified(handoff)

    def _keys(self, role):
        return keys(self.ctx.slot, role)

    def handoff_intact(self):
        """The attempt copy the proxy reads is still the bound handoff (PY F11)."""
        if self.handoff is None:
            return not (self.path/"handoff.json").exists()
        try:
            return (self.path/"handoff.json").read_bytes() == self.handoff
        except OSError:
            return False

    def ready(self, role, generations, grants):
        with exclusive(self.lock, True):
            require(not self.release.exists() and not self.staged.exists() and
                    not (self.path/"withheld").exists() and
                    not (self.path/(role+".revoked")).exists(), "closed")
            require(type(generations) is dict and set(generations) == set(self._keys(role))
                    and all(type(x) is int and 1 <= x < 2**63 for x in generations.values()), "bindings")
            require(grants == [GRANT for _ in range(sessions(self.ctx.slot, role))], "grants")
            stamp = self.clock()
            require(self.deadlines.B <= stamp <= self.deadlines.ready, "late ready")
            doc = dict(**self.meta, role=role, at=stamp, generations=generations, grants=grants)
            self.check_ready(role, doc, check_proxy=False)
            raw = encode(doc)
            atomic(self.path/(role+".ready"), raw)
            return digest(raw)

    def revoke(self, role, binding, generation):
        """Same file as wiring::interlock::Binding::revoke. Idempotent per role."""
        with exclusive(self.lock, True):
            require(binding in self._keys(role), "binding")
            path = self.path/(role+".revoked")
            if path.exists():
                return load(path)["post"]
            ready = self.path/(role+".ready")
            if ready.exists():
                require(load(ready)["generations"][binding] == generation, "stale revocation")
            published = self.release.exists()
            immutable(path, dict(at=self.clock(), binding=binding, generation=generation, post=published))
            return published

    def check_ready(self, role, doc, *, check_proxy=True):
        """V/integrated::readback uses one armed generation for all legs."""
        require(type(doc) is dict and set(doc) == {*self.meta, "role", "at", "generations", "grants"}
                and all(doc[k] == v for k, v in self.meta.items()) and doc["role"] == role
                and type(doc["at"]) is int and self.deadlines.B <= doc["at"] <= self.deadlines.ready,
                "stale ready")
        gens = doc["generations"]
        require(type(gens) is dict and set(gens) == set(self._keys(role))
                and all(type(v) is int and 1 <= v < 2**63 for v in gens.values())
                and encode(doc["grants"]) == encode([GRANT]*sessions(self.ctx.slot, role)), "stale ready")
        if role != "proxy":
            require(all(v == gens["writer"] for k, v in gens.items()
                        if k not in ("clock", "recorder", "resource")), "mixed armed generations")
        elif check_proxy:
            require(self.qualified is not None and gens["qualified"] == self.qualified, "qualified handoff")

    def references(self):
        refs = {}
        for role in self.roles:
            doc = load(self.path/(role+".ready"))
            self.check_ready(role, doc)
            refs[role] = digest(encode(doc))
        return refs

    def commit(self, expected, alive, journal, precheck, extend=None):
        """Recheck under the common lock, then one exclusive durable publication.
        `extend()` runs after the release quota and before staging (RECORD 6
        decision 1) and returns the acknowledgement digests rechecked right
        before staging."""
        with exclusive(self.lock, True):
            require(not self.release.exists() and not self.staged.exists()
                    and not (self.path/"withheld").exists(), "settled")
            # A lost launcher row before commit would leave the publication unprovable.
            require(journal.first_loss is None and journal.error is None, "recorder loss")
            require(expected == self.references(), "ready comparison")
            require(self.handoff_intact(), "handoff document")
            for role in self.roles:
                require(not (self.path/(role+".revoked")).exists(), "revoked")
                require(alive(role), "participant exit")
            with authority.veto_window(self.series_root) as vetoed:
                require(not vetoed, "veto")
                quota = precheck()
                acks = extend() if extend is not None else {}
                # A stop recorded during the final readback still precedes staging (PY F17).
                require(not (self.path/"safety-stop.json").exists(), "safety stop")
                t = self.clock()
                require(self.deadlines.publish_from <= t <= self.deadlines.publish_to, "release window")
                doc = dict(**self.meta, ready=expected, at=t, quota=quota)
                doc["id"] = digest(encode(doc))
                require(self.acknowledged(acks), "extension")
                require(journal.first_loss is None and journal.error is None, "recorder loss")
                with decision.turn(self.path, self.ctx.run) as (rows, _):
                    require(not rows, "inhibited")
                immutable(self.staged, doc)
                # A staged document may already be a publication. Never retry from here.
                require(all(alive(r) for r in self.roles) and expected == self.references()
                        and not any((self.path/(r+".revoked")).exists() for r in self.roles)
                        and not (self.path/"safety-stop.json").exists() and self.handoff_intact()
                        and self.clock() <= self.deadlines.publish_to, "late commit")
                require(not (self.path/"safety-stop.json").exists(), "safety stop")
                # No queue lock, IO readback, sync or veto acquisition in this turn.
                with decision.turn(self.path, self.ctx.run) as (rows, append):
                    require(not rows and journal.first_loss is None and journal.error is None
                            and self.clock() <= self.deadlines.publish_to, "inhibited")
                    os.link(self.staged, self.release)
                    published = self.clock()
                    append("PUBLISHED", "launcher", published)
                decision.flush(self.path)
                sync(self.path)
                synced = self.clock()
            require(journal.put(published, "publish", "launcher", release=doc["id"], synced=synced),
                    "publication gap")
            # The publication is durable only after the directory sync (PY F9).
            require(t <= published <= synced <= self.deadlines.publish_to, "post-entry deadline breach")
            return doc["id"]

    def extend(self, storage, reserved, note):
        """RECORD 6 decision 1, under the release barrier after the release
        quota: for each role whose media share exceeds its setup budget, charge
        the delta through W4 `Storage.extend_native`, write `<role>.extend`
        atomically with the W4 ledger digest after that charge, then wait until
        publish_to - EXTEND_RESERVE_US for every matching acknowledgement.
        Returns {role: digest of its acknowledgement}. A refused charge or a
        missing, late or mismatched acknowledgement raises "extension"; the
        caller withholds."""
        due = {r: x for r, x in sorted(reserved.items()) if x["media_B"] > x["budget_B"]}
        deadline = self.deadlines.publish_to-EXTEND_RESERVE_US
        sent, acks, lower, cause = {}, {}, {}, None

        def before_link():
            lower[role] = self.clock()
            require(self.deadlines.publish_from <= lower[role] <= deadline, "late extension")

        try:
            for role, x in due.items():
                require(self.clock() < deadline, "late extension")
                storage.extend_native(role, x["media_B"])
                doc = dict(from_B=x["budget_B"], ledger=storage.inventory.hexdigest(), role=role,
                           run=self.ctx.run, to_B=x["media_B"])
                atomic(self.path/(role+".extend"), encode(doc), before_link)
                sent[role] = doc
                note("extend", **doc, request_lower_us=lower[role], request_sha256=digest(encode(doc)))
            while len(acks) < len(sent):
                for role, doc in sent.items():
                    if role not in acks:
                        raw = acknowledgement(self.path, doc)
                        if raw is not None:
                            accepted = self.clock()
                            require(lower[role] <= decode(raw)["at"] <= accepted, "acknowledgement time")
                            require(accepted <= deadline, "late acknowledgement")
                            acks[role] = digest(raw)
                            note("acknowledged", role=role, accepted_us=accepted, ack_sha256=acks[role],
                                 request_sha256=digest(encode(doc)), request_lower_us=lower[role])
                if len(acks) < len(sent):
                    require(self.clock() < deadline, "late acknowledgement")
                    time.sleep(EXTEND_POLL_S)
        except (OSError, ValueError) as exc:
            cause = str(exc)[:128] or type(exc).__name__
        if cause is not None:
            note("extension_withheld", cause=cause, missing=sorted(set(due)-set(acks)))
            raise ValueError("extension")
        if acks:
            note("extended", roles=sorted(acks))
        self.request_sha = {r: digest(encode(doc)) for r, doc in sent.items()}
        return acks

    def acknowledged(self, acks):
        """Recheck right before staging: every acknowledgement is still the
        one accepted, and no role without a required extension has one."""
        if {p.stem for p in self.path.glob("*.extended")} != set(acks):
            return False
        if hasattr(self, "request_sha"):
            if {p.stem for p in self.path.glob("*.extend")} != set(acks):
                return False
            for role, sha in self.request_sha.items():
                if digest((self.path/(role+".extend")).read_bytes()) != sha:
                    return False
        for role in self.roles:
            try:
                raw = (self.path/(role+".extended")).read_bytes()
            except FileNotFoundError:
                raw = None
            if (raw is None) != (role not in acks) or (raw is not None and digest(raw) != acks[role]):
                return False
        return True

    def withhold(self):
        with exclusive(self.lock, True):
            require(not self.release.exists() and not self.staged.exists(), "possible publication")
            immutable(self.path/"withheld", dict(**self.meta, at=self.clock()))

    def verify_release(self, doc):
        body = {k: v for k, v in doc.items() if k != "id"}
        require(digest(encode(body)) == doc["id"] and
                body == dict(**self.meta, ready=self.references(), at=body["at"], quota=body["quota"]) and
                self.deadlines.publish_from <= body["at"] <= self.deadlines.publish_to, "release document")
        return doc["id"]

    def observe(self, role):
        with exclusive(self.lock, True):
            require(role in self.roles, "role")
            doc = load(self.release)
            release = self.verify_release(doc)
            stamp = self.clock()
            require(doc["at"] <= stamp <= self.deadlines.observe, "release observation")
            immutable(self.path/(role+".observed"), dict(at=stamp, release=release))
            self.observed[role] = release
            return release

    def close_generator(self, role, cause, generated):
        """Zero-production seal for a participant that never observed a release."""
        with exclusive(self.lock, True):
            require(role in self.roles and role not in self.observed and
                    not (self.path/(role+".observed")).exists(), "already released")
            immutable(self.path/(role+".closed"), dict(run=self.ctx.run, role=role, at=self.clock(),
                      generated=integer(generated), released=False, cause=cause))

    def due(self, role, when):
        return role in self.observed and self.clock() >= integer(when, self.deadlines.t0)


def publication(lock, issues, *, native_losses=None):
    """Cross-check inode, directory sync row, observation and every generation.

    True proves a publication (even with later revocations). False proves the
    withholding. None is uncertain: a possible publication consumes the retry.
    """
    from i1.records import replay
    d = lock.deadlines
    events = []
    try:
        seal = replay(lock.path/"launcher", lock.ctx.run, "launcher", events.append)
    except (OSError, TypeError, ValueError, KeyError, IndexError):
        seal = None
        issues.add("launcher", None, "gap", "launcher journal")
    commits = [row for row in events if row[2] == "publish"]
    try:
        with decision.turn(lock.path, lock.ctx.run) as (rows, _):
            if rows and rows[-1]["state"] == "INHIBITED":
                # i1_role/decision.rs trips synchronously. Its gauge can end
                # before the next poll creates the sticky <role>.loss file.
                source = rows[-1]["source"]
                if native_losses is not None and source in lock.roles and source != "proxy":
                    native_losses.add(source)
                raise ValueError("inhibited")
            require(bool(rows) == lock.release.exists() and
                    (not rows or len(commits) == 1 and commits[0][1] == rows[0]["at"]), "decision mismatch")
    except (OSError, ValueError, TypeError, KeyError):
        issues.add("launcher", None, "fault", "decision history")
    if not lock.release.exists():
        if commits or lock.staged.exists() or not seal:
            issues.add("launcher", None, "gap", "uncertain publication")
            return None
        try:
            withheld = load(lock.path/"withheld")
            require(withheld == dict(**lock.meta, at=integer(withheld["at"])), "interlock")
            if any((lock.path/(role+".observed")).exists() for role in lock.roles):
                issues.add("launcher", withheld["at"], "fault", "observed withheld release")
            if withheld["at"] > seal["through"]:
                issues.add("launcher", withheld["at"], "gap", "withholding after seal")
        except (OSError, TypeError, ValueError, KeyError):
            issues.add("launcher", None, "gap", "no interlock")
            return None
        return False
    try:
        doc = load(lock.release)
        rid = doc["id"]
        require(lock.release.samefile(lock.staged), "publication inode")
        lock.verify_release(dict(doc))
    except (OSError, TypeError, ValueError, KeyError, IndexError):
        # An exposed but unverifiable release: entry stays uncertain (PY F8).
        issues.add("launcher", None, "fault", "release document")
        return None
    if not commits or seal is None:
        issues.add("launcher", doc["at"], "gap", "publication sync")
    elif (len(commits) != 1 or commits[0][4]["release"] != rid or
          not doc["at"] <= commits[0][1] <= d.publish_to or
          not commits[0][1] <= commits[0][4]["synced"] <= min(seal["through"], d.publish_to)):
        issues.add("launcher", doc["at"], "fault", "publication mismatch")
    if (lock.path/"withheld").exists():
        issues.add("launcher", None, "fault", "release and withholding")
    if not lock.handoff_intact():
        issues.add("proxy", None, "fault", "handoff document")
    fence = commits[0][4].get("synced", doc["at"]) if commits else doc["at"]
    for role in lock.roles:
        try:
            path = lock.path/(role+".revoked")
            if path.exists():
                revoked = load(path)
                ready = load(lock.path/(role+".ready"))
                if (revoked["post"] is not True or revoked["at"] < fence or
                        ready["generations"].get(revoked["binding"]) != revoked["generation"]):
                    issues.add(role, revoked["at"], "fault", "revoked binding")
                else:
                    issues.add(role, revoked["at"], "service", "post-entry terminal")
            seen = load(lock.path/(role+".observed"))
            if seen["release"] != rid or not fence <= seen["at"] <= d.observe:
                issues.add(role, seen["at"], "fault", "observation")
        except (OSError, TypeError, ValueError, KeyError):
            issues.add(role, None, "gap", "observation")
    return True
