from pathlib import Path
import runpy
import unittest


audit = runpy.run_path(str(Path(__file__).resolve().parents[1] / 'scripts/check-plan.py'))
PLAN = '''<!-- owners:start -->
| Users | 1 | Sync | GetUsers GetUserComplete |
| Help | 8 | External | SaveAppLog |
<!-- owners:end -->
<!-- update-owners:start -->
| 1-2,4 | 2 | Messages |
| 3 | 7 | Settlement |
<!-- update-owners:end -->'''
RPCS = {'Users/GetUsers': {'scope': 'Mobile'}, 'Users/GetUserComplete': {'scope': 'Mobile'},
        'Help/SaveAppLog': {'scope': 'Gap'}}


class PlanTests(unittest.TestCase):
    def test_caller_review_is_separate_from_candidates_and_device_acceptance(self):
        sample = '''<!-- counts:start -->
| Mobile caller paths reviewed in the restricted integration (source and injected checks only) | 2 | 1 | 1 |
<!-- counts:end -->
<!-- methods:start -->
| `Read` | Mobile | Unary | [x] | [x] | — | — | [x] `local` | [x] | [ ] | [ ] |
| `Write` | Mobile | Unary | [x] | [x] | — | — | [x] `submit` | [ ] | [ ] | [ ] |
| `Sync` | Managed | Unary | [x] | [x] | — | — | [ ] | N/A | [ ] | [ ] |
| `Restricted` | Gap | Unary | [ ] | [ ] | — | — | [ ] | [ ] | [ ] | [ ] |
<!-- methods:end -->'''
        audit['caller_counts'](sample)
        for old, new in [('2 | 1 | 1', '2 | 2 | 0'), ('[x] `local`', '[ ]'),
                         ('`submit` | [ ]', '`submit` | [x]'), ('N/A', '[x]'), ('Gap', 'Managed')]:
            with self.subTest(old=old), self.assertRaises(ValueError):
                audit['caller_counts'](sample.replace(old, new))

    def test_host_signoff_is_not_inferred_from_fixture_or_dispatch(self):
        sample = '''<!-- counts:start -->
| Reviewed command dispositions (Rust host) | 1 | 0 | 1 |
| Qualified recipient policies (Rust host) | 1 | 1 | 0 |
<!-- counts:end -->
<!-- methods:start -->
| `Read` | Mobile | Unary | [x] | [x] | — | — | [ ] |
| `Write` | Mobile | Unary | [x] | [x] | typed-hints | [ ] | [ ] |
<!-- methods:end -->
<!-- updates:start -->
| 1 | `Changed` | reread | [x] | [x] |
<!-- updates:end -->'''
        audit['host_counts'](sample)
        for old, new in [('— | —', '— | [x]'), ('typed-hints | [ ]', 'typed-hints | [x]'),
                         ('reread | [x]', 'reread | [ ]'), ('1 | 1 | 0', '1 | 0 | 1')]:
            with self.subTest(old=old), self.assertRaises(ValueError):
                audit['host_counts'](sample.replace(old, new))

    def test_stage_join(self):
        self.assertEqual(audit['ownership'](PLAN, RPCS, dict.fromkeys(range(1, 5))),
                         ({'1': 2, '8': 1}, {'2': 3, '7': 1}))

    def test_drift(self):
        for before, after in [('GetUserComplete', ''), ('GetUserComplete', 'GetUsers'),
                              ('GetUsers', 'GetUnknown'), ('External', 'Command'), ('Sync', 'Query'),
                              ('| 1 |', '| 0 |'), ('1-2,4', '1-2,3'), ('1-2,4', '1,4'),
                              ('1-2,4', '2-1,4'), ('1-2,4', '1-2,5'), ('<!-- owners:end -->', '')]:
            with self.subTest(after=after), self.assertRaises(ValueError):
                audit['ownership'](PLAN.replace(before, after), RPCS, dict.fromkeys(range(1, 5)))
