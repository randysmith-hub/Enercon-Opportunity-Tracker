# Enercon Asia: Africa Opportunity Tracker
## Build Specification v0.1 (July 2026)

Scope: automated pipeline capturing tenders and leading-indicator signals for (1) EPC energy integration, (2) data center power, (3) off-grid/DRE across Africa, normalized into a scored opportunity register inside the existing LMS.

### Assumptions (flag if any are wrong before G1)
- LMS database is PostgreSQL 14+. All new objects live in a dedicated schema `opps` to isolate blast radius.
- Runtime: Python 3.11, httpx, Playwright (JS portals only), APScheduler or cron on the existing LMS host.
- Enrichment: Claude API for classification and extraction of unstructured notices; deterministic rules first, LLM fallback.
- Country tiers (drives adapter priority):
  - Tier A: Nigeria, South Africa, Kenya, Egypt, Morocco
  - Tier B: Zambia, Tanzania, Uganda, DRC, Mozambique, Ethiopia, Ghana, Senegal, Cote d'Ivoire
  - Tier C: all other AU members (covered by recall net and aggregators only)
- Effort units: S = 2-4 hrs, M = 1-2 days, L = 3-5 days per adapter, including tests.
- `VERIFY` tag = endpoint or feed known to exist but confirm exact URL/version at build time. Adapter setup step 1 is always endpoint verification; APIs move.

---

## 1. Design principles

1. Tenders are lagging indicators. The raw layer ingests financing approvals, ESIA disclosures, regulatory registrations, permits, and hiring signals with equal priority.
2. Immutable raw layer, normalized opportunity layer. Every opportunity row traces to one or more raw signals; re-normalization is always replayable.
3. Stage transitions are the alertable event, not just new records.
4. Buy where scraping ROI is poor (AFSIA, African Energy Live Data, Jorpex). Measure coverage gaps for 30 days before committing to subscriptions.
5. Compliance: respect robots.txt, no auth circumvention, no LinkedIn scraping, identified user agent with contact email, conditional GETs, 1 request per 2-5 seconds per domain, retain source attribution on every record.

---

## 2. Data model (PostgreSQL DDL)

```sql
CREATE SCHEMA IF NOT EXISTS opps;

CREATE TYPE opps.segment AS ENUM
  ('epc_integration','data_center','off_grid_dre','ci_industrial');

CREATE TYPE opps.opp_stage AS ENUM
  ('signal','financing','esia_disclosed','prequal_eoi','tender_live',
   'awarded','construction','operational','frozen','cancelled');

CREATE TYPE opps.access_method AS ENUM
  ('api','rss','html_static','html_js','auth_portal','email_alert','manual');

CREATE TYPE opps.signal_type AS ENUM
  ('tender_notice','eoi_prequal','award','financing_approval','esia_disclosure',
   'permit_license','news','job_posting','program_announcement');

CREATE TABLE opps.sources (
  source_id         serial PRIMARY KEY,
  name              text NOT NULL UNIQUE,
  tier              smallint NOT NULL,            -- 1..5 per source register below
  entry_url         text NOT NULL,
  access            opps.access_method NOT NULL,
  cadence           text NOT NULL,                -- 'daily','weekly','monthly','event'
  languages         text[] DEFAULT '{en}',
  auth_required     boolean DEFAULT false,
  cost_usd_month    numeric DEFAULT 0,
  parser_version    text,
  active            boolean DEFAULT true,
  last_success_at   timestamptz,
  consecutive_failures int DEFAULT 0
);

CREATE TABLE opps.entities (
  entity_id         serial PRIMARY KEY,
  canonical_name    text NOT NULL UNIQUE,
  aliases           text[] DEFAULT '{}',
  entity_type       text NOT NULL CHECK (entity_type IN
    ('developer','epc','dc_operator','utility','gov_agency','dfi',
     'mining','telecom_esco','funder','other')),
  country_hq        text,
  website           text,
  linkedin_url      text,
  relationship      text DEFAULT 'cold' CHECK (relationship IN
    ('cold','contacted','registered_vendor','active','partner')),
  needs_review      boolean DEFAULT false,
  created_at        timestamptz DEFAULT now()
);

CREATE TABLE opps.raw_signals (
  signal_id         bigserial PRIMARY KEY,
  source_id         int NOT NULL REFERENCES opps.sources,
  signal_type       opps.signal_type NOT NULL,
  url               text NOT NULL,
  native_ref        text,                         -- source's own ID if any
  title             text,
  country           text,
  published_at      date,
  captured_at       timestamptz DEFAULT now(),
  content_hash      char(64) NOT NULL,            -- sha256 of canonical fields
  payload           jsonb NOT NULL,
  extraction_version text,
  processed         boolean DEFAULT false,
  UNIQUE (source_id, content_hash)
);
CREATE INDEX ON opps.raw_signals (processed) WHERE processed = false;
CREATE INDEX ON opps.raw_signals (country);

CREATE TABLE opps.opportunities (
  opportunity_id    bigserial PRIMARY KEY,
  dedup_key         text NOT NULL UNIQUE,
  title             text NOT NULL,
  segment           opps.segment NOT NULL,
  capability_tags   text[] DEFAULT '{}',          -- controlled vocab, sec 3
  country           text NOT NULL,
  stage             opps.opp_stage NOT NULL DEFAULT 'signal',
  procurement_route text,                          -- icb, ncb, rfq, vendor_framework, private_mep
  est_value_usd     numeric,
  value_confidence  text CHECK (value_confidence IN ('stated','estimated','unknown')),
  funders           text[] DEFAULT '{}',
  funding_instrument text,
  published_at      date,
  deadline_at       date,
  eligibility       jsonb DEFAULT '{}',            -- {local_partner_req, bbbee, csd, ncdmb, ungm,...}
  fit_score         smallint,
  fit_breakdown     jsonb,
  status            text DEFAULT 'active' CHECK (status IN
    ('active','watch','pursue','submitted','won','lost','dead')),
  owner             text,
  notes             text,
  first_seen_at     timestamptz DEFAULT now(),
  last_seen_at      timestamptz DEFAULT now()
);
CREATE INDEX ON opps.opportunities (segment, stage);
CREATE INDEX ON opps.opportunities (country);
CREATE INDEX ON opps.opportunities (deadline_at);
CREATE INDEX ON opps.opportunities (fit_score DESC);

CREATE TABLE opps.opportunity_signals (
  opportunity_id bigint REFERENCES opps.opportunities ON DELETE CASCADE,
  signal_id      bigint REFERENCES opps.raw_signals,
  PRIMARY KEY (opportunity_id, signal_id)
);

CREATE TABLE opps.opportunity_entities (
  opportunity_id bigint REFERENCES opps.opportunities ON DELETE CASCADE,
  entity_id      int REFERENCES opps.entities,
  role           text NOT NULL CHECK (role IN
    ('buyer','funder','epc_prime','developer','owner_engineer')),
  PRIMARY KEY (opportunity_id, entity_id, role)
);

CREATE TABLE opps.stage_events (
  event_id        bigserial PRIMARY KEY,
  opportunity_id  bigint NOT NULL REFERENCES opps.opportunities ON DELETE CASCADE,
  from_stage      opps.opp_stage,
  to_stage        opps.opp_stage NOT NULL,
  evidence_signal bigint REFERENCES opps.raw_signals,
  occurred_at     timestamptz DEFAULT now()
);

CREATE TABLE opps.merge_queue (
  id              bigserial PRIMARY KEY,
  opportunity_a   bigint REFERENCES opps.opportunities,
  opportunity_b   bigint REFERENCES opps.opportunities,
  similarity      numeric,
  resolved        boolean DEFAULT false,
  created_at      timestamptz DEFAULT now()
);

CREATE TABLE opps.review_queue (
  id              bigserial PRIMARY KEY,
  signal_id       bigint REFERENCES opps.raw_signals,
  reason          text,
  resolved        boolean DEFAULT false,
  created_at      timestamptz DEFAULT now()
);

-- Working views
CREATE VIEW opps.v_live_tenders AS
  SELECT * FROM opps.opportunities
  WHERE stage = 'tender_live'
    AND (deadline_at IS NULL OR deadline_at >= CURRENT_DATE)
  ORDER BY fit_score DESC NULLS LAST, deadline_at;

CREATE VIEW opps.v_stage_changes_7d AS
  SELECT o.opportunity_id, o.title, o.country, o.segment,
         e.from_stage, e.to_stage, e.occurred_at
  FROM opps.stage_events e
  JOIN opps.opportunities o USING (opportunity_id)
  WHERE e.occurred_at >= now() - interval '7 days'
  ORDER BY e.occurred_at DESC;

CREATE VIEW opps.v_source_health AS
  SELECT name, tier, cadence, last_success_at, consecutive_failures, active
  FROM opps.sources
  ORDER BY consecutive_failures DESC, last_success_at ASC NULLS FIRST;
```

Requires `CREATE EXTENSION IF NOT EXISTS pg_trgm;` for fuzzy dedup (extension creation is a G1 item, note it in the changelog).

---

## 3. Capability vocabulary and fit scoring

Controlled `capability_tags` mapped to Enercon product lines:
`genset_controls`, `synchronization`, `hybrid_controller`, `bess_integration`,
`mv_switchgear`, `lv_switchgear`, `substation_bop`, `transformers`, `ngr`,
`scada_ems`, `cloud_monitoring`, `harmonic_filters`, `plant_automation`.

Fit score (0-100), computed at normalization, weights configurable:

| Component | Weight | Rule of thumb |
|---|---|---|
| Capability match | 30 | Fraction of scope keywords hitting the tag vocabulary |
| Funder / payment security | 15 | DFI or export-credit backed = full; sovereign unbacked = half; unknown = quarter |
| Eligibility feasibility | 15 | Open ICB or private procurement = full; local-entity mandatory = via-partner discount |
| Segment priority | 10 | data_center = 10, off_grid_dre = 9, epc_integration = 8, ci_industrial = 7 |
| Geography | 10 | Tier A = 10, Tier B = 7, Tier C = 3 |
| Value band | 10 | Sweet spot USD 0.2M-15M contract value for a controls/BOP scope |
| Timing runway | 10 | Deadline >= 21d = full; 14-20d = half; < 14d = zero |

Thresholds: >= 70 pursue (instant alert), 50-69 watch (digest), < 50 archive.

---

## 4. Source register and adapter specs

### Wave 1: structured sources, build first (highest signal per engineering hour)

| # | Source | Entry point | Access | Signal | Cadence | Effort | Notes |
|---|---|---|---|---|---|---|---|
| 1 | World Bank procurement notices | search.worldbank.org/api/v2/procnotices `VERIFY` | api | tender_notice, eoi_prequal, award | daily | S | JSON; filter energy sectors + AFR country codes; fields incl. notice_type, deadline, project_id. Anchor adapter. |
| 2 | World Bank projects | search.worldbank.org/api/v3/projects `VERIFY` | api | financing_approval | daily | S | Board approvals precede procurement by 3-9 months; join to #1 on project_id. |
| 3 | World Bank documents (ISR/ESIA) | search.worldbank.org API, wds endpoint `VERIFY` | api | esia_disclosure | weekly | M | ESIA publication is a 6-18 month leading indicator; also catches ISR restructurings (freeze risk, e.g. DISREP-type injunctions). |
| 4 | TED (EU) | api.ted.europa.eu v3 `VERIFY`, free key | api | tender_notice | daily | M | Query energy CPV codes + African place-of-performance; captures EU-funded lots. |
| 5 | IFC disclosures | disclosures.ifc.org | html_js (JSON backend via devtools) | financing_approval, esia_disclosure | weekly | M | Private-sector projects (DC operators, IPPs, C&I) pre-construction. High value for segments 1 and 2. |
| 6 | AfDB procurement | afdb.org/en/projects-and-operations/procurement | html_static | tender_notice, eoi_prequal | daily | M | Paginated list, PDF notices; parse title/country/deadline from list page, attach PDF link. Add Mission 300 news feed as secondary page. |
| 7 | UNDP procurement | procurement-notices.undp.org | html_static | tender_notice | daily | S | Stable list + detail pages; health/school solarization lots. |
| 8 | SA eTenders (OCDS) | ocds-api.etenders.gov.za `VERIFY` | api | tender_notice, award | daily | S | OCDS releases; filter energy keywords + CIDB electrical classes. |
| 9 | Eskom tender bulletin | tenderbulletin.eskom.co.za | html_static | tender_notice | daily | S | Simple table; substations, switchgear, BESS lots appear here. |
| 10 | NERSA registration list | nersa.org.za published registers | html_static + xlsx/pdf diff | permit_license | on release (~monthly) | M | Best free leading indicator for SA private PPA/wheeling: buyer, MW, location. Diff on registration number. |
| 11 | Operator careers (ATS APIs) | boards-api.greenhouse.io/v1/boards/{token}/jobs; api.lever.co/v0/postings/{org} | api | job_posting | daily | S | Config-driven list of DC operators + developers; MEP/electrical roles in new geos = build signal. Map each target's ATS during setup. |
| 12 | Datacenter Dynamics Africa | datacenterdynamics.com RSS `VERIFY` | rss | news | daily | S | Keyword filter: country names + MW + operator names from entities table. |

### Wave 2: stable portals and low-volume feeds

| # | Source | Entry point | Access | Signal | Cadence | Effort | Notes |
|---|---|---|---|---|---|---|---|
| 13 | NERC mini-grid permits (NG) | nerc.gov.ng registers | html_static/pdf | permit_license | monthly | M | Permit = funded developer entering procurement within 6-12 months. |
| 14 | REA Nigeria / DARES | rea.gov.ng | html_static | program_announcement, tender_notice | daily | S | HTML diff on news + DARES pages; Minimum Subsidy Tender awardees are the buyer list. |
| 15 | SA IPP Office | ipp-projects.co.za | html_static | program_announcement, award | event | S | Bid window determinations; preferred bidders become EPC-award targets. |
| 16 | Nigeria NOCOPO | nocopo.bpp.gov.ng `VERIFY` OCDS | api/html | tender_notice | daily | M | OCDS-based but patchy quality; filter TCN, NDPHC, ministries of power. |
| 17 | Kenya PPIP | tenders.go.ke, OCDS feed `VERIFY` | api/html | tender_notice | daily | M | Add KETRACO and Kenya Power tender pages as sub-sources. |
| 18 | Zambia ZPPA e-GP + CFIP page | zppa.org.zm; Ministry of Energy CFIP | html_js | tender_notice, program_announcement | daily/event | M | CFIP windows mandate on-site BESS: direct capability match. |
| 19 | Uganda EGP | egpuganda.go.ug | html_js | tender_notice | daily | M | Tier B; build after Tier A complete. |
| 20 | Tanzania NeST | nest.go.tz | html_js | tender_notice | daily | L | JS-heavy; defer or cover via aggregator until Tier B build. |
| 21 | MASEN / ONEE / EETC / NREA newsrooms | masen.ma; one.org.ma; eetc.net.eg; nrea.gov.eg | html_static | news, tender_notice | weekly | M | North Africa coverage without fighting captcha-prone national portals. |
| 22 | ADCA | africadca.org | html_static | news, program_announcement | weekly | S | Reports, member moves, event exhibitor lists (account mapping). |
| 23 | Operator + developer newsrooms | config list (~25 URLs: Teraco, Vantage, Equinix, ADC, OADC, Raxio, IXAfrica, Rack Centre, Onix, PAIX, Khazna, N+One, Scatec, AMEA, Globeleq, CrossBoundary, Husk, Engie EA, etc.) | rss/html diff | news | daily | M | One generic diff adapter, per-source config. Seeds stage transitions to construction. |
| 24 | GOGLA Mission 300 tracker | gogla.org/mission300 | html_static | program_announcement | monthly | S | Country compact targets and program links; low churn. |
| 25 | BGFA / SEforALL UEF / Zafiri / GEAPP / PIDG group | beyondthegrid.africa; seforall.org; energyalliance.org; pidg.org | rss/html diff | financing_approval, program_announcement | weekly | S | Capital events that trigger downstream equipment procurement. |
| 26 | ESI Africa tenders + newsletter | esi-africa.com/tenders | rss/html | tender_notice, news | daily | S | Cheap recall on utility tenders. |
| 27 | Agence Ecofin (FR) | agenceecofin.com RSS `VERIFY` | rss | news | daily | S | Francophone deal flow; route through FR-capable classifier. |
| 28 | 2merkato (ET) | 2merkato.com | html_static | tender_notice | daily | S | Free headlines; subscription only if Ethiopia becomes priority. |

### Wave 3: recall net and NLP layer

| # | Source | Entry point | Access | Signal | Cadence | Effort | Notes |
|---|---|---|---|---|---|---|---|
| 29 | Search sweeps | SerpAPI or Google Programmable Search JSON API | api | news, tender_notice | daily | M | Query bank in EN/FR/PT: ("EOI" OR "RFP" OR "appel d'offres" OR "concurso") x (mini-grid, BESS, "data centre", substation, hybrid) x country names. URL-dedupe, LLM-classify before raw insert. |
| 30 | Jorpex / GlobalTenders | jorpex.com (advertised from ~$49/mo); globaltenders.com | email_alert | tender_notice | daily | S | Ingest via parsed email alerts, not site scraping. Trial 30 days, keep if it fills >15% coverage gap. |
| 31 | Sector press set | Energy Capital & Power, TechCabal, ITWeb, MyBroadband, Semafor Africa | rss | news | daily | S | Feeds into same classifier as #29. |

### Registered and paid channels (no scraping; BD-owned)

| Channel | Action | Rationale |
|---|---|---|
| Odyssey Energy Solutions | Register vendor account week 1 | DART aggregated procurement (~$125M equipment pipeline across NG/SL/MG) plus DARES-adjacent tenders run on-platform. |
| UNGM | Free registration + saved searches; parse the alert emails into raw_signals via a dedicated mailbox | ToS-clean ingestion of UNOPS/UN tenders without fighting the ASP.NET portal. |
| AFSIA membership | Quote and trial | 100+ live solar tenders and 30k-project database; likely replaces 6-8 planned adapters for solar. |
| African Energy Live Data | Quote | Definitive African power project database; use exports for entity seeding and stage backfill. |
| IJGlobal or Infralogic | Optional, later | Financial close tracking for segment 1; only if EPC-sub strategy scales. |
| LinkedIn | Sales Navigator saved searches + account alerts, weekly manual review; optional licensed job-postings feed (Coresignal / Bright Data) later | Never scrape directly; account-ban and ToS risk is not worth it. |

---

## 5. Pipeline architecture

Adapter contract (one module per source):

```python
class Adapter(Protocol):
    source_name: str
    def fetch(self, since: datetime) -> list[RawDoc]: ...
    def parse(self, doc: RawDoc) -> list[RawSignal]: ...
```

Runner: for each active source due per cadence, fetch, parse, upsert into `raw_signals` (hash-dedup via unique constraint), update source health. Failures increment `consecutive_failures`; 3 consecutive failures flags the source in `v_source_health` and pages the digest.

Enrichment worker (processes `processed = false`):
1. Deterministic rules: country extraction, MW/value regex, deadline parsing, signal_type from source defaults.
2. LLM pass (Claude): segment, capability_tags, stage, buyer entity string, confidence. Confidence < 0.7 routes to `review_queue`.
3. Entity resolution: exact normalized name, then alias array, then pg_trgm >= 0.9; otherwise create entity with `needs_review = true`. Seed `entities` with the ~60 named targets from the eligibility analysis before first run.
4. Opportunity upsert: `dedup_key = sha1(country || segment || normalized_title_tokens)`; fuzzy pass (trgm similarity >= 0.82 within same country + segment) writes to `merge_queue`.
5. Stage inference: signal_type maps to stage floor (financing_approval -> financing, esia -> esia_disclosed, tender_notice -> tender_live, award -> awarded). Stage only moves forward unless evidence says frozen/cancelled; every move writes `stage_events`.

Alerting:
- Instant (email/Slack): new opportunity with fit_score >= 70 and runway >= 14 days; any stage transition on status in (watch, pursue); new NERSA or NERC registration matching capability tags.
- Weekly digest (Mon 06:00 UTC): new opportunities by segment, stage changes, deadlines inside 21 days, merge/review queue size, source health exceptions.

---

## 6. LMS integration and change management runbook

Everything below is mandatory per protocol, regardless of perceived risk. The dedicated `opps` schema is the structural rollback guarantee: v0.1 touches zero existing LMS objects until G4.

**G0: Pre-flight (before any DDL)**
- `git commit` current LMS repo state; tag `lms-pre-opptracker-v0.1-YYYYMMDD`.
- `pg_dump --schema-only <lms_db> > ddl_snapshots/pre_opptracker_YYYYMMDD.sql`.
- Verification figures: script capturing `count(*)` for every existing table (all non-opps schemas) written to `verification/pre_g1_counts.csv`, committed.
- Open structured changelog (template below).

**G1: Schema migration (additive only)**
- Single transaction applying Section 2 DDL plus `pg_trgm` extension. Nothing outside schema `opps` is created or altered.
- Verify: rerun count script, diff vs pre_g1 = zero rows changed; `information_schema` diff shows only `opps.*` objects and the extension.
- Rollback: `DROP SCHEMA opps CASCADE;` then rerun count script, confirm zero diff. Rehearse the rollback once on staging before production G1.

**G2: Ingestion dry run (raw layer only)**
- Wave 1 adapters write only to `opps.sources` and `opps.raw_signals`.
- Verify gates: every adapter yields >= 1 signal; intra-run duplicate-hash rate < 5%; fetch error rate < 10%; count script confirms zero writes outside `opps`.
- Stop-and-rollback: disable scheduler, `TRUNCATE opps.raw_signals;`.

**G3: Normalization live**
- Verify gates: zero orphan foreign keys; merge_queue < 15% of opportunities; manual spot-check of 20 opportunities against source URLs (country, deadline, value correct); fit_score distribution is not degenerate.
- Rollback: truncate `opportunities`, `stage_events`, link tables; raw layer preserved, normalization replayable after fix.

**G4: LMS surfacing (first stage that may touch existing objects)**
- For every existing LMS view/cache/dashboard component modified: `CREATE TABLE backup.<object>_pre_opptracker AS SELECT * FROM <object>;` for tables/caches, `pg_get_viewdef` saved to `ddl_snapshots/` for views, fresh git tag, changelog entries per object.
- Pre-write explicit rollback SQL per object (restore view from saved DDL, repoint dashboard, restore cache from backup table); rehearse on staging.
- Verify: dashboard smoke tests pass; pre-change verification figures reproduce on all unchanged components.

Changelog template (one row per action, maintained live during execution):

| ts_utc | operator | gate | action | objects | verification result | rollback tested | notes |
|---|---|---|---|---|---|---|---|

---

## 7. Execution plan

**Week 1**
- G0 and G1 under protocol.
- Pipeline skeleton: runner, sources registry, health tracking.
- Adapters 1, 2, 9, 10, 11, 12 (WB procurement + projects, Eskom, NERSA, careers, DCD).
- Parallel BD actions: Odyssey vendor registration, UNGM registration + saved-search alerts to the ingest mailbox, Jorpex trial, seed entities table with named targets.

**Week 2**
- Adapters 4, 5, 6, 7, 8 (TED, IFC, AfDB, UNDP, SA eTenders).
- Enrichment worker, fit scoring, dedup and merge queue.
- G2 and G3 gates; first weekly digest ships end of week.

**Weeks 3-4**
- Wave 2 by country tier (13-17 first), newsroom diff set, Ecofin, recall net (29, 31).
- Review-queue view surfaced in LMS (this is G4; full protocol applies).
- Buy/no-buy decision on AFSIA and African Energy using 30-day coverage-gap data: count opportunities they surfaced that the pipeline missed.

**Definition of done for v0.1:** 20+ active sources green in `v_source_health`, weekly digest live, at least one pursue-grade opportunity per segment validated manually against source, rollback rehearsed and documented for G1 and G4.
