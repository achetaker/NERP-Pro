# Ecola ERP Pro — Integrated MPS/MRP Engine: Comprehensive Design Plan

**Author role:** Senior ERP Systems Architect & UI/UX Design Lead
**Status:** Draft v1.0
**Scope:** Master Production Schedule (MPS) + Material Requirements Planning (MRP) engine for the Ecola ERP Pro hub, integrating SAP, Odoo, and Oracle EBS spokes plus internal WMS modules.

---

## 1. Executive Summary

Ecola ERP Pro is the **centralized planning brain** in a hub-and-spoke topology. External ERPs (SAP, Odoo, Oracle EBS) and the internal WMS are **data sources** (demand, inventory, BOMs, lead times) and **execution sinks** (purchase requisitions, work orders). Ecola never pretends to own transactional truth — it owns *planning truth*, continuously reconciled against each spoke's actuals.

The engine is decomposed into three planes:

1. **Integration Plane** — connectors, canonical data model, sync orchestration, reconciliation.
2. **Planning Plane** — demand management, MPS scheduling, RCCP, MRP netting/explosion, lot-sizing, pegging, release orchestration.
3. **Experience Plane** — the "Liquid Glass" planning workbench: high-density grids, glass-card dashboards, side-drawer deep-dives, exception inbox, sync health monitor.

**Recommended stack:** React 19 + TypeScript (Vite), Zustand + TanStack Query/Table/Virtual on the front end; Node.js (NestJS) services; PostgreSQL 16 (partitioned, row-level security for multi-tenancy); Redis (hot planning cache + locks); Kafka (or NATS JetStream) for sync/CDC events; WebSocket/SSE gateway for real-time grid updates. The MRP explosion kernel is a stateless worker pool (Node worker threads; Rust/WASM kernel as a later optimization) so planning runs scale horizontally per tenant.

---

## 2. Architecture Overview

```
┌────────────────────────────  ECOLA ERP PRO (HUB)  ────────────────────────────┐
│                                                                                │
│  EXPERIENCE PLANE      Planning Workbench · Glass Dashboards · Exception Inbox │
│        ▲ WebSocket/SSE + REST/GraphQL                                          │
│  PLANNING PLANE        Demand Hub → MPS Engine → RCCP                          │
│                        MRP Kernel (Netting → Lot-Size → Offset → Explosion)    │
│                        Pegging · Action Messages · Release Orchestrator        │
│        ▲ canonical events (Kafka topics, tenant-partitioned)                   │
│  INTEGRATION PLANE     Canonical Data Model · Sync Orchestrator                │
│                        Reconciliation Engine · Tenant/Connection Manager       │
│        ▲                                                                       │
│  CONNECTOR SDK   ┌──────────┬───────────┬──────────────┬───────────┐           │
└──────────────────│ SAP      │ Odoo      │ Oracle EBS   │ Ecola WMS │───────────┘
                   │ OData v4 │ JSON-RPC  │ REST/ISG +   │ internal  │
                   │ + IDoc/  │ + webhook │ Open Iface   │ event bus │
                   │ BAPI     │ automations│ Tables      │           │
                   └──────────┴───────────┴──────────────┴───────────┘
```

**Key principles**

- **Canonical first.** Every spoke record (material, BOM, stock, order) is normalized into a canonical model with `(tenant_id, source_system_id, external_ref)` lineage before planning ever sees it.
- **Snapshot-based planning.** MRP runs against an immutable *Planning Snapshot* (inventory, receipts, demand frozen at T0) so results are explainable and reproducible even while syncs continue.
- **Plan vs. actual separation.** Ecola writes planned orders to its own store; only the Release Orchestrator pushes firmed documents to spokes — with idempotency keys and confirmation callbacks.
- **Tenant isolation everywhere.** Postgres RLS on `tenant_id`, per-tenant Kafka partitions, per-connection rate limits, per-tenant planning worker queues. One tenant can run SAP + Odoo simultaneously; a plant/site maps to exactly one execution system per document type.

---

## 3. Systems Decomposition Table

| # | Component | Responsibility (one sentence) | Inputs | Outputs | UI Pattern |
|---|-----------|-------------------------------|--------|---------|------------|
| 1 | **Tenant & Connection Manager** | Registers tenants and their ERP connections (credentials, endpoints, site-to-system routing) and enforces isolation. | Admin config; OAuth/API creds; site↔system mapping | Connection registry; routing table consumed by Sync + Release | Glass settings panel with connection "health orbs" (pulsing status dots on frosted cards) |
| 2 | **Connector Framework (SAP / Odoo / Oracle adapters)** | Translates each spoke's native API into canonical entities and canonical commands back into native writes. | SAP: OData v4 (`API_MATERIAL_STOCK_SRV`, `API_PRODUCTION_ORDER_2_SRV`), IDoc/BAPI for batch; Odoo: JSON-RPC on `product.product`, `stock.quant`, `mrp.bom`, `purchase.order`; Oracle EBS: ISG REST + Open Interface Tables (`PO_REQUISITIONS_INTERFACE_ALL`, `WIP_JOB_SCHEDULE_INTERFACE`) | Canonical entity streams (Kafka): `material.upserted`, `stock.snapshotted`, `bom.upserted`, `order.status_changed`; write receipts with external doc numbers | No direct UI; surfaced via Sync Health Monitor (#5) |
| 3 | **Canonical Data Model (CDM) Registry** | Defines and versions the hub-wide schemas (Material, BOM, Routing, StockPosition, Demand, SupplyOrder) with per-source field mappings and UoM/calendar conversion. | Raw connector payloads; mapping rules; UoM tables; factory calendars | Validated canonical records with lineage (`source_system_id`, `external_ref`, `synced_at`) | Mapping editor: two-pane drawer, source fields left, canonical fields right, drag-to-map with live preview |
| 4 | **Sync Orchestrator** | Schedules and executes delta/full syncs per connection (webhooks where available, cursor-based polling elsewhere) with backoff, retry, and idempotent upserts. | Connection registry; change cursors; Odoo webhook automations; SAP change pointers; EBS concurrent-program polling | Freshness metadata per entity (`as_of` watermark); sync run logs; `sync.failed` events | Sync Health Monitor: frosted status rail with per-connection freshness gauges |
| 5 | **Sync Health Monitor (UI)** | Gives planners and admins a live view of data freshness, failures, and mismatch counts per connection. | Sync run logs; freshness watermarks; reconciliation deltas | Drill-down to failing entity batches; retry / re-map actions | Persistent slim glass rail (right edge, thumb-reachable on tablet); expands to full-screen glass sheet |
| 6 | **Reconciliation & Conflict Engine** | Detects and resolves discrepancies between Ecola's planned state and spoke actuals (cycle counts, order changes) using per-field source-of-truth policies. | Latest canonical snapshots; Ecola planning state; conflict policy matrix; cycle-count adjustment events | Adjusted planning inputs; `data.mismatch` exceptions; audit trail of overrides | "Diff cards": side-by-side glass cards (Ecola value vs. ERP value) with a one-tap **Accept ERP / Keep Plan / Investigate** segmented control |
| 7 | **Demand Management Hub** | Aggregates independent demand — sales orders, transfer demand, and forecasts — into time-phased gross requirements per item/site. | Sales orders (SAP `API_SALES_ORDER_SRV`, Odoo `sale.order`, EBS OM tables); forecast uploads/API; manual demand entry; forecast-consumption rules | Time-phased Gross Requirements per (item, site, bucket); demand change events | Demand grid with inline glass "chip" editors; forecast-vs-actual sparkline column |
| 8 | **MPS Engine** | Produces the master schedule for end items: time-phased planned production quantities honoring frozen/slushy/liquid time-fence zones. | Gross requirements (#7); on-hand & receipts snapshot; item planning policy (fences, min/max, safety stock); firmed MPS rows | MPS rows per (item, site, bucket): planned qty, ATP, projected available balance; input to MRP explosion | **Planning Workbench grid** (see §6): items as rows, weekly/daily buckets as columns, time-fence zones tinted through the glass |
| 9 | **Rough-Cut Capacity Planner (RCCP)** | Validates the MPS against critical work-center capacity using bills of resources, flagging overloads before MRP commits detail. | MPS rows; bill-of-resources; work-center calendars/capacity from spokes | Load-vs-capacity per work center per bucket; overload exceptions back to MPS grid | Capacity heat-strip docked under the MPS grid; tap a hot cell → side drawer with contributing orders |
| 10 | **BOM & Routing Registry** | Maintains versioned, effectivity-dated multi-level BOMs and routings unified from all spokes for explosion. | SAP `API_BILL_OF_MATERIAL_SRV`; Odoo `mrp.bom`/`mrp.bom.line`; EBS `BOM_STRUCTURES_B`; engineering-change events | Resolved single-level component lists (scrap %, effectivity applied) for the MRP kernel | Indented-BOM tree in a right side-drawer with level indent guides and effectivity badges |
| 11 | **Inventory & Supply Snapshot Service** | Freezes a consistent picture of on-hand (nettable stock only), scheduled receipts, and open orders per item/site at planning-run start. | `stock.quant`/`MARD`-equivalents via CDM; open POs/WOs/transfers; stock-status rules (exclude blocked/QC/consignment per policy) | Immutable Planning Snapshot keyed by `run_id`; snapshot diff vs. previous run | Snapshot timestamp pill on the workbench header ("Data as of 07:42 · 3 sources fresh") |
| 12 | **MRP Netting & Explosion Kernel** | Level-by-level (low-level-code order), computes net requirements, applies lot-sizing and lead-time offsets, and explodes dependent demand down the BOM. | Planning Snapshot (#11); MPS rows (#8); BOM registry (#10); item policies (lot rule, lead times, safety stock, yield/scrap) | Planned orders (make/buy/transfer) with start/due dates; reschedule-in/out and cancel recommendations; full pegging graph | Runs headless; results stream into the workbench grid with a subtle "ripple" refresh animation |
| 13 | **Pegging & Explanation Service** | Answers "why does this order exist?" by tracing every planned order up to the demand that caused it and down to its components. | Pegging graph from kernel; order/demand records | Pegging chains; root-cause annotations on exceptions | Side drawer with vertical pegging timeline (demand at top, planned order at bottom), each hop a tappable glass node |
| 14 | **Action Message Center (Exception Inbox)** | Prioritizes planner-actionable exceptions — reschedule, expedite, cancel, shortage, mismatch, sync failure — deduplicated and grouped. | Kernel recommendations; RCCP overloads; reconciliation mismatches; sync failures | Ranked exception queue; bulk-action commands to Release Orchestrator | Inbox of stacked glass cards, swipe-to-act on touch (accept right, snooze left), keyboard-driven on desktop |
| 15 | **Release Orchestrator** | Converts approved planned orders into real documents in the correct execution system (PR/PO to SAP/Odoo/EBS purchasing, WO to owning ERP or WMS) with idempotent, confirmed writes. | Approved planned orders; site↔system routing (#1); connector write APIs; approval rules | External doc numbers linked back to planned orders; release audit log; failure events → #14 | Confirmation glass sheet: summary of documents about to be created per target system, with per-system icons, then progress ticks |
| 16 | **Planning Run Manager** | Schedules and executes MPS/MRP runs (nightly regenerative, on-demand net-change, what-if simulation) per tenant with resource quotas. | Run triggers (cron, manual, event-driven net change); tenant quotas | Run records (`run_id`, scope, duration, stats); simulation sandboxes | "Run" button with liquid progress ring; what-if runs open in a visually distinct amber-tinted glass workspace |

---

## 4. Planning Logic Specification

### 4.1 Netting (mandatory formula)

For each item *i*, site *s*, bucket *t*, processed in **low-level-code order** (so all parent demand is known before a component is netted):

```
GrossRequirements(i,s,t)   = IndependentDemand + DependentDemand (from parent explosions)
ProjectedAvailable(t)      = ProjectedAvailable(t-1) + ScheduledReceipts(t) + PlannedReceipts(t)
                             − GrossRequirements(t)
NetRequirements(i,s,t)     = max(0, GrossRequirements(t) + SafetyStock(i,s)
                             − ProjectedAvailable(t-1) − ScheduledReceipts(t))
```

Rules:
- **Safety stock** is netted as a floor on projected available (violating it creates a net requirement even with zero demand). Safety *time* is supported as an alternative: due dates are advanced by the safety-time offset instead of inflating quantity.
- **Nettable stock only:** blocked, in-QC, and consignment stock are excluded per item policy at snapshot time (#11); the exclusions are visible in the pegging drawer so planners can see *why* on-hand in the ERP ≠ nettable on-hand in Ecola.
- Scheduled receipts already inside the **frozen fence** are never rescheduled automatically — the kernel emits *reschedule-in/out messages* instead of moving them.

### 4.2 Lot-sizing (batch sizing)

Applied to `NetRequirements` before offsetting, per item policy:

| Rule | Behavior | Guard rails |
|------|----------|-------------|
| Lot-for-lot (LFL) | Planned order = net requirement per bucket | Rounding to UoM precision |
| Fixed order qty (FOQ) | Multiples of a fixed batch | `ceil(net / FOQ) × FOQ` |
| Min / Max / Multiple | Clamp to min, cap at max (split into multiple orders above max), round up to multiple | Splitting preserves pegging to originating demand |
| Period order qty (POQ) | Consolidate N buckets of net requirements into one order | Consolidation never crosses a time fence |
| EOQ (optional) | Economic order quantity from carrying/ordering cost | Recompute quarterly from cost masters |

Scrap/yield: component qty = `parent_qty × qty_per × (1 + scrap%)`; assembly yield inflates the planned order itself.

### 4.3 Lead-time offsetting

```
OrderStart = OrderDue − (FixedLeadTime + VariableLeadTime × Qty) − SafetyTime
```

- Computed on the **factory calendar of the executing site** (each spoke's working calendar is synced into the CDM); purchased items use vendor lead time + goods-receipt processing time.
- If `OrderStart < today`, the order is flagged **past-due-start** and surfaces as an *expedite* action message rather than being silently compressed.

### 4.4 Time fences (MPS)

- **Frozen zone** (0 → demand time fence): no automatic changes; only manual firmed orders; automatic messages only.
- **Slushy zone** (→ planning time fence): quantities adjustable, timing fixed; changes require planner confirmation.
- **Liquid zone:** fully computed by the engine.

Fence zones are a *visual layer* in the grid (see §6), not just data.

---

## 5. Conflict Handling & Error States

### 5.1 Source-of-truth policy matrix

| Data class | Owner (truth) | Ecola behavior on conflict |
|------------|---------------|----------------------------|
| On-hand inventory, cycle counts | External ERP / WMS | **ERP always wins.** A cycle-count adjustment invalidates affected snapshot rows → targeted net-change re-plan for impacted items only. |
| BOM / routing masters | External ERP (engineering) | ERP wins; Ecola flags in-flight planned orders built on the stale BOM version. |
| Planned orders (unreleased) | **Ecola** | Ecola wins; spokes never see them until release. |
| Released orders (PO/WO) | External ERP | ERP status wins; if the ERP reschedules or cancels a released order, Ecola re-nets and raises an action message. |
| Planning parameters (safety stock, lot rules) | Configurable per tenant | Default: Ecola overlay wins for planning, with a "diverges from SAP MRP1 view" badge. |

### 5.2 Cycle-count override flow

1. WMS/ERP posts an inventory adjustment → connector emits `stock.adjusted`.
2. Reconciliation Engine diffs against the last Planning Snapshot; if |Δ| exceeds the item's tolerance (absolute or %), it marks affected plan rows **stale**.
3. Stale rows render in the grid with a soft amber shimmer; a **net-change re-plan** for the affected low-level-code subtree is queued automatically (debounced 5 min to batch bursts of counts).
4. The Exception Inbox logs the override with before/after values — planners never discover silently changed numbers.

### 5.3 Error-state design patterns (Liquid Glass)

| State | Trigger | Visual pattern | Recovery affordance |
|-------|---------|----------------|---------------------|
| **Sync Failure** | Connector run fails / auth expires | Affected connection's health orb pulses red; dependent grid columns get a **frosted "condensation" overlay** (increased blur + 60% desaturation) signalling "this data is fogged, not gone"; freshness pill turns amber: "SAP · stale 42 min" | Overlay carries a single glass button: **Retry sync** (admin) / **Plan with stale data** (planner, logged) |
| **Data Mismatch** | Reconciliation delta > tolerance | The specific cell shows a split-fill treatment — plan value top, ERP value bottom in a lighter tint — with a ⚠ corner tick; never a modal | Tap → Diff Card drawer with **Accept ERP / Keep Plan / Investigate** |
| **Partial release failure** | Release Orchestrator: 8/10 docs created, 2 failed | Progress sheet keeps succeeded rows with green ticks, failed rows expand in place with the spoke's error message translated to plain language | **Retry failed only** (idempotency keys make it safe) |
| **Stale snapshot** | Planning run older than tenant SLA | Whole-grid header tint shifts from neutral to warm; "Data as of…" pill becomes tappable CTA | One-tap **Refresh & re-plan** |
| **Kernel run failure** | Explosion aborts (bad BOM cycle, etc.) | Full-screen empty-state glass panel with the offending item chain rendered as a pegging fragment ("Cycle: A → B → A") | **Open BOM in drawer** deep link |

Design rule: errors **degrade transparency, never remove content** — stale/failed data stays visible under frost so planners keep context, and every error surface has exactly one primary recovery action.

---

## 6. UX/UI Design System — Planning Grid ("Liquid Glass")

### 6.1 Design tokens

```css
:root {
  /* Glass surfaces */
  --glass-bg:        rgba(255,255,255,0.55);
  --glass-bg-dark:   rgba(28,28,32,0.55);
  --glass-blur:      saturate(180%) blur(20px);
  --glass-border:    1px solid rgba(255,255,255,0.35);
  --glass-radius:    16px;          /* cards */  --glass-radius-sm: 10px; /* cells, chips */
  --shadow-float:    0 8px 32px rgba(17,24,39,0.12);

  /* Planning semantics (dual-encoded: color + icon/shape, WCAG AA on glass) */
  --plan-ok:         #30A46C;   /* balanced */
  --plan-watch:      #F5A623;   /* soft alert: reschedule suggested, stale data */
  --plan-critical:   #E5484D;   /* shortage, past-due-start, safety-stock breach */
  --plan-firmed:     #0A84FF;   /* firmed / planner-owned rows */
  --plan-simulated:  #B87A2B;   /* what-if workspace tint */

  /* Time-fence zone tints (rendered UNDER the glass layer) */
  --fence-frozen:    rgba(10,132,255,0.07);
  --fence-slushy:    rgba(245,166,35,0.06);
  --fence-liquid:    transparent;

  /* Density typography */
  --font-grid:       "SF Pro Text", "Inter", system-ui;
  --font-numeric:    "SF Mono", "IBM Plex Mono", monospace; /* tabular numerals */
  --size-cell:       12.5px;  --size-cell-lh: 1.25;
  --size-rowlabel:   13px;    --weight-rowlabel: 590;
  --cell-pad:        6px 8px;  --row-height: 30px;   /* comfortable */
  --row-height-dense: 24px;                          /* density toggle */
}
```

### 6.2 Grid rules

- **Structure:** items × time buckets, virtualized both axes (TanStack Virtual) — 10k rows × 52 buckets at 60 fps. Frozen left column stack: item, site badge, source-system glyph (SAP/Odoo/EBS mini-icon), planner code.
- **Numerals:** always tabular monospaced, right-aligned; zeros rendered as faint `·` to cut visual noise in sparse grids.
- **Row anatomy per item (expandable):** Gross Reqs / Scheduled Receipts / Projected Available / Net Reqs / Planned Orders — the classic MRP record as expandable sub-rows, so density stays high when collapsed.
- **Color coding:** cell background stays glass; semantics use a 3px left-edge cell bar + tinted numeral (`--plan-critical` etc.), never full-cell fills — full fills destroy the glass aesthetic and overwhelm at density. Critical cells add a small filled triangle tick (shape channel for color-blind users).
- **Time fences:** continuous vertical tint bands (`--fence-*`) beneath the glass with a hairline boundary; the "today" line is a 1.5px vivid vertical rule with a floating date lozenge.
- **Interactions & motion:**
  - Hover/focus: cell lifts with `transform: translateY(-1px)` + soft inner glow, 120 ms ease-out.
  - Edit-in-place: cell morphs into a glass chip input (spring animation, 180 ms); commit ripples a subtle highlight down dependent cells (visualizing the explosion cascade), stagger 20 ms/level, total ≤ 400 ms.
  - Re-plan refresh: changed cells cross-fade with a one-time "liquid shimmer" sweep; unchanged cells do not animate (motion = change signal).
  - `prefers-reduced-motion`: all of the above collapse to instant state swaps with a 2 s fading outline.
- **Deep-dives — side drawers, never modals:** pegging trace, indented BOM, order detail, and diff cards open in a right-anchored glass drawer (40% width desktop, full-sheet bottom drawer on tablet/mobile so actions sit in the **thumb zone**). The grid stays live and scrollable behind the drawer.
- **Thumb-zone ergonomics (tablet):** global actions (Run MPS, Release, Exceptions) live in a floating glass dock at bottom-center; destructive/confirm actions render in the lower third of sheets; swipe gestures on exception cards mirror inbox conventions.
- **Dashboards:** KPI glass cards (service level, projected stockouts, capacity load, sync freshness) with sparklines; cards are tappable and open the workbench pre-filtered — the dashboard is navigation, not a report.

---

## 7. Data Flow Narrative

**Demand Entry → MPS Run → MRP Explosion → Purchasing/Work-Order Trigger**

1. **Demand enters the hub.** Overnight and via webhooks, connectors pull sales orders and forecasts from SAP (OData), Odoo (JSON-RPC), and EBS (ISG REST). The CDM normalizes UoMs, sites, and calendars; the Demand Hub consumes forecast against actual orders and produces time-phased **Gross Requirements** per item/site. A planner can also key demand directly into the demand grid (chip editor), tagged as manual with full audit lineage.
2. **Snapshot freeze.** A planner (or the nightly Planning Run Manager) triggers an MPS run. The Snapshot Service freezes nettable on-hand, scheduled receipts, and open orders across *all* connected spokes at T0; the workbench header pill shows "Data as of 02:00 · SAP ✓ Odoo ✓ EBS ✓". If any source is stale beyond SLA, the run either blocks or proceeds-with-frost per tenant policy.
3. **MPS run.** The MPS Engine nets end-item gross requirements against the snapshot, respects frozen/slushy fences and firmed rows, applies end-item lot rules, and writes the master schedule. RCCP immediately prices the schedule against critical work centers; overloads appear as heat-strip cells and Exception Inbox entries. The planner drags/edits MPS quantities in the liquid zone; each edit re-nets that item in real time via net-change.
4. **MRP explosion.** On MPS approval (or automatically in regenerative runs), the kernel walks items in low-level-code order: **Net = max(0, Gross + SafetyStock − ProjectedAvailable − ScheduledReceipts)**, lot-sizes the nets, offsets by lead time on the executing site's calendar, and explodes component demand to the next level — building the pegging graph as it goes. Output: planned purchase orders, planned work orders, planned transfers, plus reschedule/cancel messages for existing receipts.
5. **Planner review.** Results stream into the workbench (shimmer on changed cells). The Exception Inbox ranks what matters: past-due starts, safety-stock breaches, reschedule-outs, data mismatches. Pegging drawers explain any number in two taps.
6. **Release.** The planner selects/bulk-approves planned orders. The Release Orchestrator routes each document by the site↔system table — e.g., planned POs for Plant Hamburg → SAP purchase requisitions via OData; planned WOs for the Lyon site → Odoo `mrp.production`; requisitions for the legacy US plant → EBS `PO_REQUISITIONS_INTERFACE_ALL`. Writes are idempotent (hub-generated correlation keys) and asynchronous; confirmation callbacks attach the external document numbers back to the plan.
7. **Closed loop.** From then on, the released documents are the spokes' truth: receipt postings, WO confirmations, and cycle counts flow back through the connectors, the Reconciliation Engine diffs them against plan, and material deviations trigger targeted net-change re-plans — keeping Ecola's picture continuously honest without full nightly regenerations.

---

## 8. Multi-Tenant Scalability Design

- **Data isolation:** every table carries `tenant_id`; PostgreSQL Row-Level Security enforces it below the application layer. Large facts (plan rows, snapshots, sync logs) are list-partitioned by tenant and range-subpartitioned by planning run/date for cheap retention drops.
- **Concurrent heterogeneous connections:** a tenant registers N connections (e.g., SAP for EU plants, Odoo for APAC); the routing table binds each *site + document type* to exactly one execution system, so Release can never double-post. Connectors are stateless containers scaled per protocol; per-connection rate limiters respect each ERP's API quotas independently.
- **Planning compute:** MRP runs are queued per tenant with fair-share scheduling and per-tenant worker quotas; one tenant's 200k-item regenerative run cannot starve another's net-change. The kernel is stateless — snapshot in, planned orders out — so workers scale horizontally.
- **Eventing:** Kafka topics are keyed by `tenant_id:site` preserving per-site ordering while parallelizing across tenants.
- **Caching:** Redis namespaced per tenant for hot grid slices and ATP lookups; WebSocket fan-out is tenant-scoped rooms.
- **Config as overlay:** planning policies (fences, lot rules, tolerances, conflict matrix) resolve tenant → site → item, so one Ecola instance serves wildly different manufacturing styles simultaneously.

---

## 9. Implementation Roadmap

| Phase | Duration | Delivers |
|-------|----------|----------|
| **0 — Foundations** | 3 wks | Tenant/Connection Manager, CDM v1 (Material, StockPosition, Demand), Postgres RLS, event bus, connector SDK skeleton |
| **1 — Ingest** | 4 wks | Odoo connector (fastest to certify), Sync Orchestrator, Sync Health Monitor UI, freshness watermarks |
| **2 — MPS MVP** | 4 wks | Demand Hub, MPS netting + fences, Planning Workbench grid v1 (virtualized, glass tokens, drawers), Snapshot Service |
| **3 — MRP kernel** | 5 wks | Low-level-code explosion, lot-sizing, lead-time offsets, pegging, Action Message Center |
| **4 — Close the loop** | 4 wks | Release Orchestrator (Odoo first), Reconciliation Engine + cycle-count override flow, error-state patterns |
| **5 — Enterprise spokes** | 5 wks | SAP OData connector + release path, Oracle EBS interface-table path, RCCP, what-if simulation workspace |
| **6 — Hardening** | ongoing | Multi-tenant load tests (2 tenants × mixed spokes), chaos tests on sync failure, WCAG audit of glass surfaces |

**Acceptance criteria (engine):** reproducible runs (same snapshot ⇒ identical plan), netting formula verified against a golden-dataset test pack (incl. safety stock, scrap, POQ across fences), 100k-item regeneration < 5 min, net-change < 15 s for a 3-level subtree.

---

## 10. Open Questions

1. Should ATP (available-to-promise) be exposed to external order-capture systems in v1, or remain planner-facing?
2. Forecast engine: import-only at first, or embed statistical forecasting (this design assumes import-only for MVP)?
3. Per-tenant choice needed: block planning runs on stale sources vs. proceed-with-frost (default proposed: proceed, logged).
