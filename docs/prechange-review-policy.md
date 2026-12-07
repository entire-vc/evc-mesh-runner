# Task-scoped pre-change reviewer policy

New typed v2 `PRE-CHANGE` routes may carry this `review_policy` object:

```json
{
  "version": 1,
  "family_preference": "other-family-first",
  "author_id": "00000001-0000-4000-8000-000000000001",
  "reviewer_id": "00000002-0000-4000-8000-000000000002",
  "excluded_actor_ids": ["00000001-0000-4000-8000-000000000001"],
  "author_families": ["codex"]
}
```

The producer checks current reviewer permissions, configured profiles, fresh
quota, and actor independence at selection and admission. It prefers an eligible
profile from another actual runtime family. If none is eligible, it may select
an independent actor from the author's family. The author and every participant
in preparation belong in `excluded_actor_ids`. Both arrays are sorted and unique;
actor identities are canonical UUIDs, and author families come from fresh actual
execution provenance. A lane name or a configured family alone is insufficient.

The entire policy is an additional `review_policy` key in the canonical JSON
payload used to compute `prechange_digest`. All existing package, provenance,
profile, and binding fields remain in that payload. Canonical encoding uses
sorted object keys, compact separators, UTF-8, and unescaped Unicode. The policy
must name the route's exact author, reviewer, and complete author family set.
Unknown versions, extra fields, invalid identities, or an excluded reviewer fail
closed. Policy presence never substitutes for the native execution receipt:
reviewer, profile, harness, checkout, digest, actual provider and actual model
family still have to match, as does the author's latest bound result.

Routes without this field retain their original digest and validation rules.
Historical `same_family_authorization` routes still require their exact scoped
authorization and native execution proof. A route cannot combine the new policy
with that historical authorization. A completed verdict is not re-executed to
upgrade its policy. This consumer support alone does not change selection or
admission; deploy the matching producer before using the new route format.
