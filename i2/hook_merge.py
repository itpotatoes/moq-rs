"""Build the shared register deterministically. Never execute a fragment at merge time."""
import argparse
import ast
from hashlib import sha256
import json
from pathlib import Path
import re

from i1.common import decode, require
from i2.schema import CheckClass

ROOT = Path(__file__).resolve().parents[1]
VERSION = "mv.i2.hooks.1"
MARK = "<!-- I2 generated hook inventory -->"
DEPENDENCY = {"check_class", "witness", "input_or_action", "direction", "viewer",
              "interval", "dependents", "next_action"}


# W1 base registry, excluding refreshable line numbers. A retirement needs
# explicit review and a corresponding pin change. The two historical pairs
# sharing I1 edits remain grandfathered in this exact inventory only.
HISTORICAL = "cc09a4c64b935305a8cfd6f62709649f51aae12911963c6d0e8876eda6ecc592"


OWNED = "edb4f58cf620427022c0d97851d20bb785dc26e83bd2c5208a8759f6108e896f"


# Only the complete pre-W8 inventory may make this one-way transition.
BASE_INVENTORY = "d2c6eac39c29c3dfd3ee31551805b5d85a7560cb047fbdbe29a15c7b02d6ba62"
MIGRATED_HISTORICAL = "630c25e848e061eac920397c60ba1a7e8a79bbc265ccb14115cc250052d1ebe9"

# RECORD 13 is a second, disjoint transition from the complete 777bb04
# register. Preserve the commit of the last official measurement for each ID.
Q11_BASE = "084c4ea1e436e749a41db0553682259c79da7f67a31d8971b07d5cd5917466b0"
Q11_ORIGINS = {
    "w8_lifecycle_wall": "916a898",
    "w8_q11_begin": "d4d45a2",
    "w8_q11_margin": "d4d45a2",
    "w8_q11_recheck": "d4d45a2",
    "w8_q11op_b_begin": "777bb04",
    "w8_q11op_b_wall": "777bb04",
    "w8_q11op_bind": "777bb04",
    "w8_q11op_timeout": "777bb04",
    "w8c_lifecycle_interval": "916a898",
    "w8c_lifecycle_remaining": "916a898",
    "w8py_deployment_bind_137": "bf9a4d2",
    "w8py_deployment_bind_139": "bf9a4d2",
    "w8py_deployment_bind_139_1": "bf9a4d2",
    "w8py_deployment_bind_139_2": "bf9a4d2",
    "w8py_deployment_bind_139_3": "bf9a4d2",
}

# RECORD 14 adds the comparison lead to the 3796d41 register.
LEAD_BASE = "f68fcafb2d939dc5121039a771b40ff394498a20e86cb6a700c51cb1d724c68a"
LEAD_ORIGINS = {
    "w8py_deployment_permission_101": "bf9a4d2",
    "w8py_deployment_permission_101_1": "bf9a4d2",
    "w8py_series_commit_189": "bf9a4d2",
}

# RECORD 22 moves the media validation target from the literal to MEDIA.
# Keep the mutation, test and failure site, including the old measurement.
MEDIA_BASE = "783149956eef558b22effa7747137065a6821895ba11f32571714d59b942cb77"
MEDIA_ORIGINS = {"intfix_cap": "bf9a4d2"}

# RECORD 63, control pool limit for I2. The last measurements of the
# replaced rows precede this amendment and are preserved as history.
S3_BASE = "d1fe80db9a1fae0cf2a74752c0da2b38aa44050352c13791980ee0293fdc73a2"
S3_ORIGINS = {
    "intfix2_fan_in": "bf9a4d2",
    "intfix2_poll_totals": "bf9a4d2",
    "intfix3_span_price": "bf9a4d2",
    "w1b_pins_contract_digest": "bf9a4d2",
    "w1b_pins_schema_digest": "bf9a4d2",
    "w3_tasks": "feecb78",
    "w4_storage_task": "0b97785",
    "w8_bound_framing": "0b97785",
    "w8_planned_census": "0b97785",
    "w8_planned_monitor": "0b97785",
    "w8bp_extend_charge": "0b97785",
    "w8bp_extend_ledger": "0b97785",
    "w8bp_runner_usage": "0b97785",
    "w8bp_media_avail": "0b97785",
    "w8bp_media_share": "0b97785",
    "w8bp_reserved_media": "0b97785",
    "w8bp_setup_census": "0b97785",
    "w8bp_setup_horizon": "0b97785",
    "w8bp_setup_samples": "0b97785",
    "w8bp_work_reserved": "3592970"
}

# Old and new row fingerprints include occurrence, test and exact failure
# sites. The first generation's measurements are from cb7e7a7.
MIGRATIONS = {
    "intfix2_fan_in": (
        "cf7117c6716ad43a375ae977b76a107453f4fd99685d9ec369f8844c43614d1d",
        "3e32b2884d8c0396c8de1fdbcf4632327a43bff07f34321fc283423a58b851f5", "KILLED_PINNED"),
    "intfix2_poll_totals": (
        "68b5a42192724cad9018fdc752375ef3bbcf6ac0141183096a8a5a2add097d57",
        "f91af51fb41803d29ec5f1a92dd981df22ffb8ecde34e658550da8479e835fe6", "KILLED_PINNED"),
    "intfix3_span_price": (
        "ec02ad1f0f0b7a94008960c9df71dfda38182b997651776dfba2c92d7823f311",
        "43450e567faab13ec9cea193d34fc7b106ccd205fc98359efb3777c300848c82", "KILLED_PINNED"),
    "w1b_pins_contract_digest": (
        "b87722a5a3dee1f3ecf979398cb681e53a74913bc732ff1071abc29c07a3e812",
        "8d115248192c81a9b08edf135acfea473450b92e12f184732877a3d20b2fefd9", "KILLED_PINNED"),
    "w1b_pins_schema_digest": (
        "cc275ea58492c7954d4340e6fad07cf19c56c37264b160fa9a5f0024710211c3",
        "7d0ef148d77d761fc5d0c810cc2dbd93bb7a2b844354a816156c2f6fbafec6c3", "KILLED_PINNED"),
    "w3_tasks": (
        "7f5fe43f251c51d8d65f332027ab3ae039a0a67e8f53a1ce29ad74b4b43817a8",
        "ef049c21aba3698119d7a30ae5b28d324ea8ef375749ebe43471a642e0b1ddcd", "KILLED_NEWPIN"),
    "w4_storage_task": (
        "977ff4d750f43c55029748d5e45c97e5bdc6c4eb82c00b41a962e131d35384a3",
        "2b7271dd583a1aa820c8705562fa32d7e4127f9b0ee855acfb10ca683004ab6a", "KILLED_PINNED"),
    "w8_bound_framing": (
        "66acda8cda8dc59b41bd49a475cb0cae382077ff54a51aa3360f66c2f7931800",
        "5e20919770f4314a71b451df8cccab6d21ec9f0efae43195080ac4a8f229783c", "KILLED_NEWPIN"),
    "w8_planned_census": (
        "caef18fd862e847a320a41dfc6238956192b4d8857623c03a0b38bf73ba810ed",
        "0953f6b217fdb403d2f76d45a389f6dae3308e3e4fdd44d30e0ab6a66c90c176", "KILLED_NEWPIN"),
    "w8_planned_monitor": (
        "578f08204adc71445f06a2d89afaec06c2d545560e09b123e59814d483782e81",
        "8bf06db1404aa18fe6b141870ca0f36e1781c7acefdf1da58630afc0817b86cb", "KILLED_NEWPIN"),
    "w8bp_extend_charge": (
        "980b0e7d71c02bb81c7ac59bec6450de19f0c5a9613fda3913d834d0591d240d",
        "702559a53010359d93e91ca2c27dec9569ffdead3cd7484ae3ed3dded50ef552", "FAILED_ELSEWHERE"),
    "w8bp_extend_ledger": (
        "9a0103735666ef4d9e8c6c0c916aa02d06d499528349b5e0929b321a173be297",
        "1eb1fa43a66521ecbb3e711027a445595d35007d4b56bad1f4e2910753072fdd", "FAILED_ELSEWHERE"),
    "w8bp_runner_usage": (
        "c11bd9d45be9eb27120c38c1acaf05803ddf459a8ea2561c0886e60ee51a4882",
        "1912ad871ae4e55058720a0a6cd4b0201aa6f85d60d30942ce0dff82c8832ffe", "FAILED_ELSEWHERE"),
    "w8bp_media_avail": (
        "358a9aa22dd53a92f465165eab6c5b81ac7c437b6f5d34814e081cc5b4ed0efa",
        "5f62d5122cec1f6fe58511ab28554eeb09dbe2b53d401d171a0122f8f82aea0f", "FAILED_ELSEWHERE"),
    "w8bp_media_share": (
        "93ca86440e264417629d6e414d46e013793ff987dcd0e88af5910218f30b1f05",
        "d851f7a78353cab0a7739a913a419f0d36f50deda735215ef648f549344f2913", "FAILED_ELSEWHERE"),
    "w8bp_reserved_media": (
        "63c626966fd033f93d424adc4fde529e52016a2280d36c3be681a13a3cfcfffa",
        "bf7fa125711c0bc02a6d94ed43b4a1d22c8434a0176e39cd08b01b06f7a269c1", "FAILED_ELSEWHERE"),
    "w8bp_setup_census": (
        "68501d486e0884a433332a8b1b768d1d09d0c0ad7dae7d4360c7dcfd865bafcc",
        "e4b26230397e2c2fda98c84ea23d2af95e532cdc19880840d12997f6865fa323", "KILLED_NEWPIN"),
    "w8bp_setup_horizon": (
        "caa99df78c595af597ef67d8480d1c8216a3ff6a814a9d632f723c83d645c047",
        "fe8d92189499b4c8b183b6b11757f8c98ddeb7d516b254754ffc3eb3bca7acb7", "KILLED_NEWPIN"),
    "w8bp_setup_samples": (
        "70516284582a471177d37857c4198e7d36347f60f8923cea374d93bfb3c2a009",
        "058623851f885ec119bc22a0b0bda2e3c1b8cd41489c6e612ee6f679718332d0", "KILLED_NEWPIN"),
    "w8bp_work_reserved": (
        "212ae972e1c560be785e3afdf34cf11ca993f5bdc4ad64aa294b0c3cec9d2883",
        "d18508dafbf4890dc010743fdc80b62b5e719c6b274b91372f59f748b947698d", "KILLED_NEWPIN"),
    "int2a_caps": (
        "e724485597642536e2aba78c6fe9c075987640d23ff27684d6485dc56a170348",
        "710a47c9e5d9b215b99b4b09f3d920d24caade7722c042020d4875c0375fdf0b", "BUILD_FAIL"),
    "locked_revocation": (
        "ab9d037fc634f655f36379e31a5ad95703e06fac99b3a45a47d9c19ece1a9aa9",
        "f302848cb8b0668f193b9659776523763f809c89792a1fab065afbcb8382cf78", "KILLED_NEWPIN"),
    "overflow_evidence": (
        "7b58cb9247e48c69346059aa70d707ab95990aec1b7245100ac03f11227bf28d",
        "0395b9d221f9be2553d8d6669346ced86989a7ced69eeb05d32bdd4cac351070", "FAILED_ELSEWHERE"),
    "w1b_cursor_clean_zero": (
        "a66314167a9736e2c8a75e0f8230af08de7fad928b87a9c54240258a9d725d89",
        None, "SURVIVED"),
    "w1b_cursor_durable": (
        "8eb2034314a85fc8e506a01703b5105d8a6de64b076d37fd2cd76d6c6f8630ed",
        "2d0eff578d8ac2efc70ab7f452e10ec41fb41f8e596fd693e996d66e5c1edfdf", "KILLED_PINNED"),
    "w1b_cursor_flush": (
        "f025609c1f2eb9e7af1c86d496207c152b388273dcb3880156c73d82a496fa10",
        "847d27d457425654420aac246807c14bb2ff24627fb9a1da9a56f20966c71e65", "KILLED_PINNED"),
    "w1b_cursor_produced": (
        "5dece7178a7fafb136b24e6af49e521fc632b41f96107697fdbf3ee2c770f261",
        "3378e199dac96294b2b7f7edc218242ed8eaed15fbd22f06b0c344f882f16171", "SURVIVED"),
    "w1b_cursor_settled": (
        "2ca2a40fd3ec984e67a71a659368c459a922d74e6645383ab3c08b623278ed71",
        "77fad4403d668b3c27e03cda4419664054f77717a1d316d6ccfbaecb8a3fbc19", "KILLED_PINNED"),
    "w2_late_decision": (
        "aafe4116079302643d22c12a54a72017da38fc56c32795fbcafdcb2704921078",
        "c9f7e4ed281c0407ecf1a0bec8d7d1ac7ca342236220fcec912265e12faa19a9", "SURVIVED"),
    "w4_loss_stop": (
        "ed61fceec82996c78fd76cc5149dbef9024264f46d5a7889582fbd206b7d45d2",
        "f2d6342edf40350cd253b14805036811d43835da7cc1dc2063a4a5a6bff140ac", "KILLED_NEWPIN"),
    "w5_closing": (
        "7c35359d9ade8c89383f13447e38fec5e5d3f5dd25f6a49bbd1c78dd9b07ce92",
        None, "SURVIVED"),
    "w5_outcome": (
        "46aecc446d8d821804cae1502cb89618dbb056d82463182a3f535fd8628a7984",
        "134bed7dfbb69ef6edb0bedf7c73f846d98a816271afd5e7efbd1e03e7d152ff", "KILLED_PINNED"),
    "w5_service": (
        "6d0ec24b838a76c534035db3bb704d0c28a403e80ccd1302652e7d2f51c85387",
        "ca413ad5b5b82fee5ce0b0ec8d26b8fd8eb9795b0cb25ef6e3b038133b73c0e7", "KILLED_PINNED"),
    "w6_watchdog_send": (
        "3d0058bd6af555722ccc35a6915be1a568ec8a8b3f8c549f51e1c83056566fba",
        "9b1899e306ab759517f485d001698c6e66f6a7897a18933a96e2a016e2bbf716", "KILLED_NEWPIN"),
    "w7_control_bytes": (
        "a8ca8e17066ec3486016dff2055f6f2cba3aae2a79faee8df22006c86ad3d9dd",
        None, "SURVIVED"),
    "w7_control_count": (
        "51c272983d8b72a20bb51fe5e5be2fecb365b55703d1b1af45b74a03e31fff0a",
        None, "SURVIVED"),
    # RECORD 13
    "w8_lifecycle_wall": (
        "a82acd50198f71864b08f852a0b72003909297e2d871b21c4edbf46d69f5f450",
        "c920e1e1036eae20206c5e599b19a745769457368954a1579e2fe2c8e5ce8dd5", "KILLED_NEWPIN"),
    "w8_q11_begin": (
        "5c226cc3d8c1a392c36cd15ae01ac36ae977416247742fe180789b97b826d7a4",
        None, "KILLED_NEWPIN"),
    "w8_q11_margin": (
        "0cd240c88621c92923ee9c08890c8aaedeb6483c684892a31a76a579ced9743b",
        None, "KILLED_NEWPIN"),
    "w8_q11_recheck": (
        "5e76af7af565931f2ae7e92625618148c4938da198f4918a770d1cc4b0d0fbac",
        "736fe15b1315344ae2bae50acdeeeb8ce888d785d145d0480ec9cde67e6d4d90", "KILLED_NEWPIN"),
    "w8_q11op_b_begin": (
        "e3d2d92697d54f3541b858cdd9e19119c6b714dddbf9a3518774bb41bf357636",
        "85b9db6d9d65aa36460becde9d18910e772c5b7fdbebd84ece34ed2ad8bf0399", "KILLED_NEWPIN"),
    "w8_q11op_b_wall": (
        "4fef9fadb3f06f49de9974b5164a7a04873a94fa8917a0dfdb3e5e0c29d975e9",
        None, "KILLED_NEWPIN"),
    "w8_q11op_bind": (
        "faf1ffb82ec1c993789a5b36923412cc5f7357b469ecaf3a4faf0d9be09086a7",
        "918e6eff25f2e886e270ed4a0a3a0bb2103f0b6530a321a69891a7fa3c9a2531", "KILLED_NEWPIN"),
    "w8_q11op_timeout": (
        "204c689b91d164b7b3f83c6b4c7fd4d99265d282a635c08eb2cf618681c0522f",
        None, "KILLED_NEWPIN"),
    "w8c_lifecycle_interval": (
        "32c97e3406f5b9cf614f08fdba4dc979b6951f21b1da672dad2f9d7128ffc6b8",
        None, "KILLED_NEWPIN"),
    "w8c_lifecycle_remaining": (
        "cff1e995e5f0a74d631a63b4fd60ee2b9291fc01388d7db3ff936193414c4b35",
        None, "KILLED_NEWPIN"),
    "w8py_deployment_bind_137": (
        "64471ec662119718231701d0c890bb3383534c3ce0abfdde88df1d98e0dc7c37",
        "ad56a34d1f9f1d9cc6d1f191f46cdf01805c6b0da485c6125859277ba53551f6", "KILLED_NEWPIN"),
    "w8py_deployment_bind_139": (
        "540d4a8d7476b07bce8addc4d5b10902c86d2a7e679329be6efca2324cea5ac4",
        "3061c062e883fb2e80bb2a71422ac6f0fcb05fab45db1d37218a9582a054f131", "KILLED_NEWPIN"),
    "w8py_deployment_bind_139_1": (
        "d3751deda4c0bdbaebb7da3b0f9a702122584b7acea227cbdf0200bbabb363aa",
        None, "KILLED_NEWPIN"),
    "w8py_deployment_bind_139_2": (
        "1301af81198aebfca4c35aaf817255fb71fb2229dfb17d405c44dae85e3304b6",
        "234bb30ea80c31fb1676da80217917983faeece982bced7885a408787dad53f1", "KILLED_NEWPIN"),
    "w8py_deployment_bind_139_3": (
        "709de5a81f8323174444b5ef7230e1e371485d2828cc1c61e6d8ee05a4004fd8",
        None, "KILLED_NEWPIN"),
    # RECORD 14
    "w8py_deployment_permission_101": (
        "0942d4cdfeee8da29d64d0037923ebf256e520cd5acd12d8558a10ebe0a5e487",
        "cce74ae93889927bfe4a346e3554afb6799280696821a63f1c2cdfd71a3f2573", "KILLED_NEWPIN"),
    "w8py_deployment_permission_101_1": (
        "038e5badcb64db82cbb95729701d956ba24c668a99f71db6f9d4ffccb0a0ea7e",
        "4cda8f74f1c9355fcba1bf3d5a06834e71ccc3b12ee0ec5fa27d103f54c9b9f4", "KILLED_NEWPIN"),
    "w8py_series_commit_189": (
        "9162baea9f477c3d54a00ad1de1f162ac016a924a2797bd2a79a22ef094586e1",
        "c46bfdc964182babc12b0463c66dc2668185f8918613b8708d9a1e36dcba650e", "KILLED_NEWPIN"),
    "intfix_cap": (
        "5b4a368a923f7ca9276ca2aa40a24ab0e5112469c282e2a06d2aaf684b72db70",
        "88cad0764403c432a5221bff4c358798c3c5cc1985d7def2ff95e971e7e4fe47", "KILLED_PINNED"),
}

RETIREMENTS = {
    "w1b_cursor_clean_zero": "The independent CLEAN duration condition already excludes zero elapsed. Positive time with zero production stops regardless of verdict.",
    "w5_closing": "The checked binding equates closing_batch_valid and the separately required event validity.",
    "w7_control_bytes": "The final wire charge replaces this initial value before use.",
    "w7_control_count": "The final object count replaces this initial value before use.",
    "w8_q11_begin": "RECORD 13 removes the checker B begin countdown.",
    "w8_q11_margin": "RECORD 13 removes the checker settlement forecast.",
    "w8_q11op_b_wall": "RECORD 13 removes the continuous operator settlement maximum.",
    "w8_q11op_timeout": "RECORD 13 removes the pre-dispatch B timeout. The grant window and epoch check remain.",
    "w8c_lifecycle_interval": "RECORD 13 removes the A begin to B result maximum. The interval remains diagnostic.",
    "w8c_lifecycle_remaining": "RECORD 13 removes the planned B allowance at the locked spend.",
    "w8py_deployment_bind_139_1": "RECORD 13 removes the preliminary B begin cutoff.",
    "w8py_deployment_bind_139_3": "RECORD 13 removes the upper equality boundary for preliminary B begin.",
}

# Only historical rows have no fragment from which to read their new form.
HISTORICAL_UPDATES = {
    "overflow_evidence": dict(before='self.lose(at,role,"queue");',
                              failure_at="moq-transport/src/i1/record.rs:400:17"),
    "locked_revocation": dict(matches=2, occurrence=1,
                              failure_at="moq-transport/src/session/wiring/interlock.rs:77:9",
                              failure_reason="assertion failed: link.live()"),
}


def fingerprint(rows, deferred):
    frozen = [{k: v for k, v in row.items() if k != "line"} for row in rows]
    return sha256(json.dumps([frozen, deferred], sort_keys=True).encode()).hexdigest()


def migrate(data, old, prior):
    """Validate each transition, retaining the original rows outside kept."""
    first = "i2_migration_history" not in data
    if first:
        require(data.get("inventory_sha256") == BASE_INVENTORY, "unreviewed migration base")
    historical = HISTORICAL if first else MIGRATED_HISTORICAL
    require(fingerprint(old, data.get("deferred", [])) == historical, "historical registry drift")
    current = {row["id"]: row for row in old} | prior
    history = data.setdefault("i2_migration_history", {})
    q11 = data.get("inventory_sha256") == Q11_BASE
    lead = q11 or data.get("inventory_sha256") == LEAD_BASE
    media = lead or data.get("inventory_sha256") == MEDIA_BASE
    s3 = data.get("inventory_sha256") == S3_BASE
    pre_s3 = MIGRATIONS.keys() - S3_ORIGINS.keys()
    pre_media = pre_s3 - MEDIA_ORIGINS.keys()
    if q11:
        require(history.keys() == pre_media - Q11_ORIGINS.keys() - LEAD_ORIGINS.keys(),
                "Q11 migration history drift")
    elif lead:
        require(history.keys() == pre_media - LEAD_ORIGINS.keys(), "lead migration history drift")
    elif media:
        require(history.keys() == pre_media, "media migration history drift")
    elif s3:
        require(history.keys() == pre_s3, "S3 migration history drift")
        require(fingerprint(old + list(prior.values()), data.get("deferred", [])) == S3_BASE,
                "unreviewed S3 migration base")
    elif not first:
        require(history.keys() == MIGRATIONS.keys(), "migration history drift")
    for key, (before, after, measured) in MIGRATIONS.items():
        entering = (s3 if key in S3_ORIGINS else media if key in MEDIA_ORIGINS else lead if key in LEAD_ORIGINS
                    else q11 if key in Q11_ORIGINS else first)
        origin = MEDIA_ORIGINS.get(key, LEAD_ORIGINS.get(key, Q11_ORIGINS.get(key, "cb7e7a7")))
        field = "measured_at_" + S3_ORIGINS.get(key, origin)
        if entering:
            require(key in current, "missing migration input "+key)
            history[key] = {"original": current[key].copy(), field: measured}
            if key in HISTORICAL_UPDATES:
                current[key].update(HISTORICAL_UPDATES[key])
        require(key in history, "missing migration history "+key)
        record = history[key]
        require(record["original"]["id"] == key and record.get(field) == measured
                and fingerprint([record["original"]], []) == before, "migration history drift "+key)
        if after is None:
            require(key in RETIREMENTS and (entering or key not in current), "retired ID "+key)
        elif not entering or key in HISTORICAL_UPDATES:
            require(key in current and fingerprint([current[key]], []) == after, "migration drift "+key)
    require(fingerprint(old, data.get("deferred", [])) == MIGRATED_HISTORICAL,
            "historical migration drift")
    return first or media or s3


def test_method(root, assertion):
    names = assertion.split(".")
    require(len(names) >= 4 and all(s.isidentifier() for s in names)
            and names[-1].startswith("test_"), "test name")
    path = root.joinpath(*names[:-2]).with_suffix(".py")
    require(path.resolve().is_relative_to(root) and path.is_file(), "test module")
    tree = ast.parse(path.read_text())
    require(any(isinstance(node, ast.ClassDef) and node.name == names[-2] and
                any(isinstance(defn, ast.FunctionDef) and defn.name == names[-1] for defn in node.body)
                for node in tree.body), "missing test method")


def locate(root, h, *, owned=False, edits=None):
    path = (root / h["path"]).resolve()
    require(path.is_relative_to(root) and path.suffix in (".py", ".rs")
            and path.relative_to(root).as_posix() == h["path"], "hook path")
    source = path.read_text()
    require(h["before"] and h["before"] != h["after"], "ineffective mutation")
    hits = list(re.finditer(re.escape(h["before"]), source))
    n = h["occurrence"]
    require(type(n) is int and type(h["matches"]) is int and
            len(hits) == h["matches"] and 0 <= n < len(hits), "stale edit "+h["id"])
    if owned:
        site = hits[n]
        mutant = source[:site.start()]+h["after"]+source[site.end():]
        if edits is not None:
            edit = path, sha256(mutant.encode()).hexdigest()
            require(edit not in edits, "duplicate edit")
            edits.add(edit)
        if path.suffix == ".py":
            try:
                compile(mutant, str(path), "exec")
                require(ast.dump(ast.parse(source)) != ast.dump(ast.parse(mutant)), "comment-only edit")
            except SyntaxError as exc:
                raise ValueError("mutation syntax "+h["id"]) from exc
            if h["control_keys"] == "quinn":
                # W4 mutates the reversible Python delta, then compiles the
                # resulting Quinn sources and runs the detached Rust probe.
                probe = root/"i2/tests/capture/probe.rs"
                require(h["path"] == "i2/capture/quinn.py" and
                        h["assertion"] == probe.relative_to(root).as_posix()
                        and "fn main()" in probe.read_text(), "Quinn probe")
            else:
                test_method(root, h["assertion"])
        else:
            line = source[source.rfind("\n", 0, site.start())+1:site.start()]
            require("//" not in line and not h["before"].lstrip().startswith("//"), "Rust comment")
            require(re.fullmatch(r"[\w:]+", h["assertion"]), "Rust test name")
    return source.count("\n", 0, hits[n].start())+1


def merge(root=ROOT, check=False):
    index, manual = root/"i1/hooks.json", root/"HOOKS.md"
    data = decode(index.read_bytes())
    prior = {h["id"]: h for h in data["kept"] if "owner" in h}
    old = [h for h in data["kept"] if "owner" not in h]
    deferred = data.get("deferred", [])
    ids = {h["id"] for h in deferred}
    require(len(ids) == len(deferred) and len(old) + len(prior) == len(data["kept"]),
            "duplicate previous ID")
    if "inventory_sha256" in data:
        require(data["inventory_sha256"] == fingerprint(data["kept"], deferred), "prior inventory drift")
    migrating = root == ROOT and migrate(data, old, prior)
    if root == ROOT:
        require(ids.isdisjoint(RETIREMENTS), "retired ID deferred")
        ids.update(RETIREMENTS)
    pins = root/"i2/tests/replay/kills.json"
    expected = decode(pins.read_bytes()) if pins.is_file() else {}
    edits, additions = set(), []
    for row in old:
        require(row["id"] not in ids, "duplicate historical ID")
        ids.add(row["id"])
        row["line"] = locate(root, row)
    for path in sorted((root/"i2/hooks").glob("*.json")):
        fragment = decode(path.read_bytes())
        owner = fragment["owner"]
        require(fragment["version"] == VERSION and re.fullmatch("W[1-8]|W1B|INT2A|INT_FIX1|INT_FIX2|INT_FIX3|INT_FIX4", owner)
                and path.stem == owner.lower(), "fragment version or owner")
        for item in fragment["kept"]:
            key = item["id"]
            require(re.fullmatch(r"[A-Za-z0-9_.-]+", key) and key not in ids, "duplicate ID "+key)
            dep = item["dependency"]
            require(DEPENDENCY <= dep.keys() and all(dep[k] or dep[k] == 0 for k in DEPENDENCY)
                    and isinstance(dep["dependents"], list) and dep["dependents"]
                    and CheckClass(dep["check_class"]), "unclassified hook")
            require(item["assertion"] and item["control_keys"] and item["reason"], "missing test")
            line = locate(root, item, owned=True, edits=edits)
            row = dict(item, owner=owner, line=line)
            if key in expected:
                row["failure_sites"] = expected[key]
            if key in prior:
                if migrating and key in MIGRATIONS:
                    require(fingerprint([row], []) == MIGRATIONS[key][1], "reassigned ID "+key)
                else:
                    require(fingerprint([row], []) == fingerprint([prior[key]], []),
                            "reassigned ID "+key)
            ids.add(key)
            additions.append(row)
    require(prior.keys() <= ids and additions, "missing retained ID or fragments")
    if root == ROOT:
        # Pin owned predicates separately from the mutable output file.
        baseline = sorted((h for h in additions if h["id"] in expected), key=lambda h: h["id"])
        require(len(baseline) == len(expected) and fingerprint(baseline, []) == OWNED,
                "reviewed edits or failure sites changed")
    data["i2_version"] = VERSION
    data["kept"] = old + sorted(additions, key=lambda row: row["id"])
    data["inventory_sha256"] = fingerprint(data["kept"], deferred)
    # Results stay prospective. Any source or test change invalidates the
    # previous generated register, including edits outside the exact site.
    inputs = {root/h["path"] for h in additions}
    inputs.update((root/"i2/tests").rglob("*.py"))
    inputs.update((root/"i2/tests").rglob("*.rs"))
    # Rust named assertions live in integration tests and inline libtests.
    for crate in ("moq-transport", "moq-native-ietf", "skew-moq-spike"):
        for tree in ("src", "tests"):
            inputs.update((root/crate/tree).rglob("*.rs"))
    for path in (root/"i1/hooks.py", root/"i2/hook_merge.py", root/"moq-transport/src/i1/queue.json"):
        if path.is_file():
            inputs.add(path)
    data["i2_source_sha256"] = {str(p.relative_to(root)): sha256(p.read_bytes()).hexdigest()
                                for p in sorted(inputs)}
    lines = [MARK, "", "## I2 readiness hooks", "",
             f"Retained {len(old)} historical I1 sites. The {len(additions)} I2 edits below require "
             "fresh controls at integration. No historical kill establishes a current pass.", "",
             "Run `python -B -m i2.hook_merge --check` after preparing the pinned dependency. "
             "Run named Python IDs with `python -I -B i1/hooks.py NEW_DIRECTORY ID ...`. "
             "The JSON register carries the complete dependency table.", "",
             "| ID | Owner | Site | Class | Assertion |", "|---|---|---|---|---|"]
    for h in data["kept"][len(old):]:
        lines.append(f'| `{h["id"]}` | {h["owner"]} | {h["path"]}:{h["line"]} | '
                     f'{h["dependency"]["check_class"]} | `{h["assertion"]}` |')
    if "i2_migration_history" in data:
        lines.extend(["", "### Retired edits", "",
                      "Original rows and their dated measurements remain in `i2_migration_history`.", ""])
        lines.extend(f"- `{key}` — {why}" for key, why in RETIREMENTS.items())
    outputs = {index: json.dumps(data, indent=2, ensure_ascii=False)+"\n",
               manual: manual.read_text().partition(MARK)[0].rstrip()+"\n\n"+"\n".join(lines)+"\n"}
    for file, content in outputs.items():
        if file.read_text() != content:
            require(not check, "stale register "+file.name)
            file.write_text(content)
    return len(old), len(additions)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true")
    print(merge(check=parser.parse_args().check))
