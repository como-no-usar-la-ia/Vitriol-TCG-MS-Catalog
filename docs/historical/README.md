# Historical Documentation

This directory contains archived documentation from the development process of the Catalog Service. These documents represent historical planning, issue tracking, and implementation notes that have been preserved for reference purposes.

## Purpose

The `historical/` directory serves as a repository for:
- **Implementation plans** that have been completed
- **Issue tracking documents** documenting resolved problems
- **Archived specifications** that are no longer active
- **Development notes** from specific time periods

## Why Keep Historical Documentation?

1. **Learning from mistakes**: Review past issues to avoid repeating them
2. **Onboarding**: New developers can understand the evolution of the service
3. **Auditing**: Track what was changed and why
4. **Reference**: Solutions to past problems may be relevant to future challenges

## Directory Structure

```
historical/
├── 09_NATS_ISSUES.md          # Resolved NATS implementation issues (21 issues)
├── 10_PLAN_CORRECCIONES.md    # Critical corrections applied on 2026-01-28
└── 11_MEJORAS_PENDIENTES.md   # Future improvements not yet implemented
```

## File Index

### 09_NATS_ISSUES.md

**Status**: Complete (All 21 issues resolved)

**Purpose**: Comprehensive tracking of NATS implementation issues discovered during development and testing.

**Content**:
- 21 documented issues with severity levels
- Root cause analysis for each issue
- Resolution details with code references
- Prevention measures for future development

**Key Issues Documented**:
- ISSUE-001: Consumer tight loops causing 100% CPU
- ISSUE-002: AttributeError `row.meta` vs `row.metadata`
- ISSUE-003: Memory leaks in async consumers
- ISSUE-021: OutboxRepository row indices off-by-one

**When to reference**:
- Experiencing similar NATS consumer issues
- Understanding async/await patterns in consumers
- Debugging memory or performance issues

### 10_PLAN_CORRECCIONES.md

**Status**: Complete (All corrections applied 2026-01-28)

**Purpose**: Plan for critical corrections to NATS implementation and test reliability.

**Content**:
- 6 critical issues identified
- Step-by-step correction plan
- Implementation verification steps
- Results: 74/74 tests passing

**Corrections Applied**:
1. DLQ Consumer `_running` flag check
2. `move_to_poison()` SQL LIMIT parameter
3. NatsServiceManager replacing singleton pattern
4. Default `nats_client_id` generation
5. Chunk-based commits for progress persistence
6. Queue sentinel pattern with timeout

**When to reference**:
- Understanding why certain architectural decisions were made
- Debugging similar issues in new microservices
- Reviewing correction methodology

### 11_MEJORAS_PENDIENTES.md

**Status**: Pending (Future improvements)

**Purpose**: List of planned improvements and optimizations that were not implemented in the current phase.

**Content**:
- Performance optimizations
- Feature enhancements
- Technical debt items
- Nice-to-have improvements

**Key Areas**:
- Batch processing optimization
- Enhanced monitoring and observability
- Improved error handling
- Performance tuning

**When to reference**:
- Planning next development iteration
- Identifying low-priority improvement opportunities
- Understanding technical debt

## Lifecycle of Documentation

Documentation moves through the following lifecycle stages:

```
[Active] → [Historical] → [Potentially Removed]
    ↓
[WIP]    [Completed]
```

### Active Documentation

Location: `microservices/catalog/docs/`

Purpose: Current, relevant documentation for the service.

Examples:
- `01_OVERVIEW.md` - Service overview
- `02_SCRYFALL_ADAPTER.md` - Scryfall integration docs
- `03_DATABASE_LAYER.md` - Database layer documentation
- `04_HTTP_API.md` - HTTP API reference
- `08_NATS.md` - NATS integration guide

### Historical Documentation

Location: `microservices/catalog/docs/historical/`

Purpose: Completed work, resolved issues, archived plans.

Examples:
- `09_NATS_ISSUES.md` - Resolved issues
- `10_PLAN_CORRECCIONES.md` - Completed corrections
- `11_MEJORAS_PENDIENTES.md` - Future improvements

### Removal Criteria

Historical documents may be considered for removal when:
- They are no longer referenced in any active documentation
- The information is redundant with newer documentation
- They are older than 1 year and not referenced in recent issues

**Decision process**:
1. Check for references in active docs
2. Verify if information is still relevant
3. Team consensus before removal
4. Archive to Git history (always preserved)

## Using Historical Documentation

### For New Developers

1. **Start with active docs** in `docs/` directory
2. **Review historical issues** when encountering similar problems
3. **Learn from past mistakes** documented in issues files
4. **Understand evolution** by reading completed corrections

### For Debugging

1. **Check NATS_ISSUES.md** for NATS-related problems
2. **Review corrections** in PLAN_CORRECCIONES.md
3. **Search Git history** for commit messages referencing issues

### For Planning

1. **Review MEJORAS_PENDIENTES.md** for improvement ideas
2. **Check completed corrections** to understand approach
3. **Identify patterns** in issue resolution

## Maintenance Guidelines

### Adding to Historical

When moving documentation to historical:

1. Add a summary entry to this README
2. Update the file index with purpose and status
3. Link from active docs if still relevant
4. Add migration metadata at the top of the file

```markdown
---
Archived: 2026-01-28
Reason: Completed and verified
Superseded by: None (historical reference)
Maintainer: @username
---
```

### Updating Historical

Historical documents should generally **not be updated** unless:
- Adding cross-references to new related issues
- Correcting factual errors
- Adding "see also" references

### Linking from Active Docs

When active documentation references historical information:

```markdown
For details on resolved NATS implementation issues,
see [historical/09_NATS_ISSUES.md](historical/09_NATS_ISSUES.md).
```

## Related Documentation

### Project-Level Historical

- `/docs/FASE_1_ANALISIS_COMPLETO.md` - Complete Phase 1 analysis
- `/docs/FASE_1_PLAN_ACCION.md` - Phase 1 action plan
- `/docs/FASE_1_RESULTADOS.md` - Phase 1 results summary

### Service-Level Active

- `/microservices/catalog/docs/01_OVERVIEW.md` - Current service overview
- `/microservices/catalog/docs/06_DEVELOPMENT.md` - Development guide
- `/microservices/catalog/docs/08_NATS.md` - Current NATS implementation

### Other Services

- `/microservices/library/docs/historical/` - Library Service historical docs
- Future services will follow the same pattern

## Archive Standards

All historical documentation should include:

1. **Status header**: Completed, Resolved, Pending, Superseded
2. **Date**: When the document was archived
3. **Purpose**: Why the document exists
4. **Key takeaways**: Summary of important information
5. **Related documents**: Links to related docs

## Contribute to Historical

When archiving new documentation:

1. Follow the naming convention: `NN_descriptive_name.md`
2. Add status header at the top
3. Update this README with the new entry
4. Link from relevant active docs
5. Add Git commit message: "docs: archive [document_name] to historical/"

---

**Last Updated**: 2026-01-29
**Maintainer**: Catalog Service Team
**Archive Date**: 2026-01-29
