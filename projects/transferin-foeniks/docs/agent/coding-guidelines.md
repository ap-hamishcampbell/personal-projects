# Coding guidelines

- Keep changes consistent with the existing Python 3.12+ type-annotated code
  and Ruff configuration (`pyproject.toml`, `src/transferin_foeniks/`).
- Keep workflow orchestration deterministic. Work initiated by a workflow that
  accesses external systems or fixtures belongs in Temporal activities; use
  Temporal workflow APIs for workflow time and waiting
  (`src/transferin_foeniks/workflow.py`,
  `src/transferin_foeniks/activities.py`). The API's
  `resolve_merge_reference` helper is an intentional exception: ingress uses
  this local fixture lookup to find the workflow before it can route a merge
  event, so it is not a Temporal activity (`README.md`).
- Validate notification payloads in `contracts.py` and translate invalid
  inputs or integration failures into explicit API errors
  (`src/transferin_foeniks/contracts.py`, `src/transferin_foeniks/api.py`).
- Preserve the prototype boundary: integrations are local test doubles. Do not
  introduce real external calls or send real customer data without first
  changing the documented safety and integration assumptions (`README.md`).
