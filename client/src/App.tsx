import { memo, useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState, useSyncExternalStore, type CSSProperties, type FormEvent, type MouseEvent, type PointerEvent, type ReactNode } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { actionFields } from "@hatch/space-sdk/fields" with { type: "macro" };
import type { Actions } from "../../server/src/actions";
import { api, type ApiResponse } from "./api";

const FIELDS = actionFields<typeof Actions>();

// Pass 14 （持仓列表和简报都消失了，然后重新渲染出来）: the SDK query
// client marks EVERY query invalidated after any mutation succeeds
// (refetchType "none" when the mutation has onSuccess/onSettled,
// full refetch otherwise), and evicts an invalidated query the
// moment its last observer detaches. So tapping 生成一期 marked
// home + briefing + sector invalidated for the whole generation
// wait; any remount/tab-switch/detail-open in that window evicted
// them, and the recreated queries painted skeleton/empty until
// their refetch landed — both sections disappearing and coming
// back. Every mutation here already updates/invalidates exactly
// the keys it affects (optimistic setQueryData, explicit
// invalidateQueries, job polls, server broadcasts), so all of them
// opt out of the SDK's blanket invalidation.
const SKIP_AUTO_INVALIDATE = { skipAutoInvalidate: true };

type Home = ApiResponse<typeof api, "getHome">;
type HomeStock = Home["favorites"][number];
type Detail = NonNullable<ApiResponse<typeof api, "getStockDetail">["detail"]>;
type SearchItem = ApiResponse<typeof api, "searchStocks">["items"][number];
type Analysis = NonNullable<ApiResponse<typeof api, "getAnalysis">["analysis"]>;
type Briefing = NonNullable<Home["latestBriefing"]>;
type SectorBoard = NonNullable<
  ApiResponse<typeof api, "getSectorBoards">["board"]
>;
type SectorGroupData = SectorBoard["aShare"];
type NationalTeamData = ApiResponse<typeof api, "getNationalTeamEtf">;
type NationalTeamGroup = NonNullable<NationalTeamData["data"]>["groups"][number];
type WatchlistGroup = Home["groups"][number];
type TabKey = "holdings" | "recent" | number;

// 新浪实时行情 overlay for list prices and the detail header price
// (2026-12-17). Quotes are fetched in one batch for every listed stock
// and polled every 4s during trading hours; when Sina is unreachable
// rows fall back to the cached 同花顺 price. Analysis/valuation/
// technicals/detail content stay on 同花顺.
//
// The quotes live in a tiny external store, NOT in App state
// (2026-12-18 fix for "每次列表数据刷新页面都会闪一下"): when the poll
// result was App state, every 4s poll re-rendered the whole page and
// the phone webview repainted everything — a visible full-page flash.
// Now each price cell subscribes to its own stock's entry (per-code
// listeners, so a poll wakes only the cells that moved, plus the
// source-time label) and re-renders only when that stock's price
// actually moved; unchanged rows, the list, the briefing and the
// sector board are never touched by a poll, and the scroll position
// cannot move. There is deliberately NO red/green flash tint on a
// price move: the first fix kept a pale tint that faded after 600ms,
// and with many rows moving every poll the list still twinkled
// （闪烁） — the digit change itself is the signal. A single
// failed/empty poll keeps the last good quotes instead of flipping
// every row back to the 同花顺 price (that source flip was another
// whole-list flash); only a sustained outage falls back, and
// meanwhile the source label keeps showing the last quote time, so
// staleness stays visible.
type RealtimeQuote =
  ApiResponse<typeof api, "getRealtimeQuotes">["quotes"][number];

interface RealtimeEntry {
  quote: RealtimeQuote | null;
}

const EMPTY_REALTIME_ENTRY: RealtimeEntry = { quote: null };

const realtimeEntries = new Map<string, RealtimeEntry>();
// "新浪实时 · 15:35:45" when quotes are live, null when falling back
// to 同花顺 (callers then label the 同花顺 update time instead).
let realtimeSourceLabel: string | null = null;
// Per-code listeners: a poll notifies only the stocks whose price
// moved (and the label listeners when the quote time ticks), never
// every subscribed cell on the page.
const realtimeEntryListeners = new Map<string, Set<() => void>>();
const realtimeLabelListeners = new Set<() => void>();
let realtimeRefetch: (() => Promise<void>) | null = null;
// Consecutive empty polls. One transient failure keeps the last good
// quotes (no whole-list source flip); a sustained outage still falls
// back to 同花顺 as before.
let realtimeEmptyPolls = 0;
const REALTIME_FALLBACK_AFTER_EMPTY_POLLS = 3;
// First Sina fetch settled (quotes, empty, or error). The page-entry
// auto-refresh waits for this before deciding whether the 同花顺
// background job is needed at all (pass 9, 进入页面默认会去刷新持仓
// 列表，刷新完后也会刷新）: it used to fire blindly on mount, and
// whenever the cached fallback was over 5 minutes old — nearly every
// entry — a ~minute-long job ran and its landing repainted the page
// behind the holdings list, even though the displayed prices already
// came from Sina. Now entry waits ~a second for Sina; if quotes are
// live, the server starts the job only for a stale valuation
// snapshot (tier badges), and in the common case nothing runs, no
// 刷新中… spinner appears, and there is no landing at all.
let realtimeSettled = false;
const realtimeSettleWaiters = new Set<() => void>();

function markRealtimeSettled(): void {
  if (realtimeSettled) return;
  realtimeSettled = true;
  const waiters = [...realtimeSettleWaiters];
  realtimeSettleWaiters.clear();
  for (const waiter of waiters) waiter();
}

function whenRealtimeSettled(): Promise<void> {
  if (realtimeSettled) return Promise.resolve();
  return new Promise((resolve) => {
    realtimeSettleWaiters.add(resolve);
  });
}

function subscribeRealtimeEntry(
  thscode: string,
  listener: () => void,
): () => void {
  let set = realtimeEntryListeners.get(thscode);
  if (!set) {
    set = new Set();
    realtimeEntryListeners.set(thscode, set);
  }
  set.add(listener);
  return () => {
    set.delete(listener);
    if (set.size === 0) realtimeEntryListeners.delete(thscode);
  };
}

function subscribeRealtimeLabel(listener: () => void): () => void {
  realtimeLabelListeners.add(listener);
  return () => {
    realtimeLabelListeners.delete(listener);
  };
}

function notifyRealtimeEntry(thscode: string): void {
  const set = realtimeEntryListeners.get(thscode);
  if (set) for (const listener of set) listener();
}

function notifyRealtimeLabel(): void {
  for (const listener of realtimeLabelListeners) listener();
}

function applyRealtimeQuotes(quotes: RealtimeQuote[]): void {
  markRealtimeSettled();
  // Empty = Sina unreachable this poll. Keep the last good quotes
  // through a transient failure (see above); after several empty
  // polls in a row, clear them so rows fall back to 同花顺.
  if (quotes.length === 0) {
    realtimeEmptyPolls += 1;
    if (
      realtimeEmptyPolls >= REALTIME_FALLBACK_AFTER_EMPTY_POLLS &&
      realtimeEntries.size > 0
    ) {
      const codes = [...realtimeEntries.keys()];
      realtimeEntries.clear();
      realtimeSourceLabel = null;
      for (const code of codes) notifyRealtimeEntry(code);
      notifyRealtimeLabel();
    }
    return;
  }
  realtimeEmptyPolls = 0;
  for (const quote of quotes) {
    const prev = realtimeEntries.get(quote.thscode);
    if (
      prev?.quote &&
      prev.quote.price === quote.price &&
      prev.quote.changePct === quote.changePct &&
      prev.quote.prevClose === quote.prevClose
    ) {
      // Price did not move: keep the entry object identity and do not
      // notify, so this row's cell does not re-render at all.
      continue;
    }
    realtimeEntries.set(quote.thscode, { quote });
    notifyRealtimeEntry(quote.thscode);
  }
  const latest = quotes.reduce((a, b) =>
    `${b.date} ${b.time}` > `${a.date} ${a.time}` ? b : a,
  );
  const label =
    latest.date === todayShanghai(new Date())
      ? `新浪实时 · ${latest.time}`
      : `新浪行情 · ${latest.date.slice(5).replace("-", "月")}日 ${latest.time}`;
  if (label !== realtimeSourceLabel) {
    realtimeSourceLabel = label;
    notifyRealtimeLabel();
  }
}

function useRealtimeEntry(thscode: string): RealtimeEntry {
  return useSyncExternalStore(
    (listener) => subscribeRealtimeEntry(thscode, listener),
    () => realtimeEntries.get(thscode) ?? EMPTY_REALTIME_ENTRY,
    () => EMPTY_REALTIME_ENTRY,
  );
}

function useRealtimeSourceLabel(): string | null {
  return useSyncExternalStore(
    subscribeRealtimeLabel,
    () => realtimeSourceLabel,
    () => null,
  );
}

// Cached 同花顺 fallback prices + valuation tier badges, kept in
// per-code stores instead of row props (2026-12-18, "点刷新行情页面
// 空白闪一下"; badges joined in pass 9): a price-job landing rewrites
// every stock's favLastPrice/favChangePct, and when those rode in as
// row props every holdings row re-rendered and repainted at once even
// though the displayed digits come from the Sina quote and did not
// change — ten transformed row layers re-rasterising in the same
// frame is what the phone webview showed as a blank flash (scroll
// position never moved, screenshot diff was empty). LivePrice reads
// the fallback only when no Sina quote is live, so a landing whose
// visible digits are unchanged re-renders zero rows, and a later
// quote outage still falls back to the freshest 同花顺 price. The
// tier badge works the same way: the row subscribes to its own
// stock's tier entry, so a valuation landing repaints only the badge
// (and aria-label) of a stock whose tier actually moved.
//
// Two writers, with precedence: the home payload SEEDS both stores
// (first paint, optimistic rows) but only fills codes not yet
// present — after a price landing the home payload's fallback/tier
// fields are stale relative to the stores, and a section re-render
// recording them again would flip cells/badges back. The
// authoritative writer is the ["list-prices"] query (getListPrices),
// invalidated by savePrices / detail save / analysis save; it
// overwrites. That split is what lets a price landing skip the
// ["home"] query entirely (pass 9).
interface FallbackEntry {
  price: number | null;
  changePct: number | null;
}

interface TierEntry {
  tier: HomeStock["valuationTier"];
  source: HomeStock["valuationTierSource"];
}

interface ListPriceItem {
  thscode: string;
  favLastPrice: number | null;
  favChangePct: number | null;
  favUpdatedAt: string | null;
  valuationTier: HomeStock["valuationTier"];
  valuationTierSource: HomeStock["valuationTierSource"];
}

const EMPTY_FALLBACK_ENTRY: FallbackEntry = { price: null, changePct: null };
const fallbackEntries = new Map<string, FallbackEntry>();
const fallbackEntryListeners = new Map<string, Set<() => void>>();
const tierEntries = new Map<string, TierEntry>();
const tierEntryListeners = new Map<string, Set<() => void>>();
// Freshest fallback stamp across tracked stocks, for the
// 「价格：同花顺 · 更新于 …」 source line when Sina is down. It used
// to be derived from the home payload, but price landings no longer
// re-read home (pass 9), so the label would have kept showing the
// pre-refresh time after a successful refresh.
let fallbackUpdatedAt: string | null = null;
const fallbackUpdatedAtListeners = new Set<() => void>();
let fallbackUpdatedAtNotifyPending = false;
// Notifications are deferred to a microtask: sections seed during
// render, and notifying then would setState in price cells
// mid-render. The map write itself is synchronous, so first paint and
// quote-outage fallback always read the freshest value; the deferred
// notify then re-renders only the cells/badges that actually moved.
const fallbackNotifyPending = new Set<string>();
const tierNotifyPending = new Set<string>();
let listPriceNotifyScheduled = false;

function scheduleListPriceNotify(): void {
  if (
    (fallbackNotifyPending.size === 0 &&
      tierNotifyPending.size === 0 &&
      !fallbackUpdatedAtNotifyPending) ||
    listPriceNotifyScheduled
  ) {
    return;
  }
  listPriceNotifyScheduled = true;
  queueMicrotask(() => {
    listPriceNotifyScheduled = false;
    if (fallbackUpdatedAtNotifyPending) {
      fallbackUpdatedAtNotifyPending = false;
      for (const listener of fallbackUpdatedAtListeners) listener();
    }
    const fallbackCodes = [...fallbackNotifyPending];
    fallbackNotifyPending.clear();
    for (const code of fallbackCodes) {
      // A live Sina quote is what the cell displays; a fallback-only
      // change must not re-render it (2026-12-18 pass 5: every price
      // job landing still woke all ten price cells through this
      // notify even though their visible digits never changed). The
      // map already holds the fresh fallback, and a later quote
      // outage notifies the entry itself, so the cell then reads it.
      if (realtimeEntries.has(code)) continue;
      const set = fallbackEntryListeners.get(code);
      if (set) for (const listener of set) listener();
    }
    const tierCodes = [...tierNotifyPending];
    tierNotifyPending.clear();
    for (const code of tierCodes) {
      const set = tierEntryListeners.get(code);
      if (set) for (const listener of set) listener();
    }
  });
}

function rememberListPrices(
  items: ListPriceItem[],
  authoritative = false,
): void {
  for (const item of items) {
    const prevFallback = fallbackEntries.get(item.thscode);
    if (
      (authoritative || !prevFallback) &&
      !(
        prevFallback &&
        prevFallback.price === item.favLastPrice &&
        prevFallback.changePct === item.favChangePct
      )
    ) {
      fallbackEntries.set(item.thscode, {
        price: item.favLastPrice,
        changePct: item.favChangePct,
      });
      fallbackNotifyPending.add(item.thscode);
    }
    const prevTier = tierEntries.get(item.thscode);
    if (
      (authoritative || !prevTier) &&
      !(
        prevTier &&
        prevTier.tier === item.valuationTier &&
        prevTier.source === item.valuationTierSource
      )
    ) {
      tierEntries.set(item.thscode, {
        tier: item.valuationTier,
        source: item.valuationTierSource,
      });
      tierNotifyPending.add(item.thscode);
    }
    if (
      item.favUpdatedAt &&
      (!fallbackUpdatedAt || item.favUpdatedAt > fallbackUpdatedAt)
    ) {
      fallbackUpdatedAt = item.favUpdatedAt;
      fallbackUpdatedAtNotifyPending = true;
    }
  }
  scheduleListPriceNotify();
}

function useFallbackUpdatedAt(): string | null {
  return useSyncExternalStore(
    (listener) => {
      fallbackUpdatedAtListeners.add(listener);
      return () => {
        fallbackUpdatedAtListeners.delete(listener);
      };
    },
    () => fallbackUpdatedAt,
    () => null,
  );
}

function useTierEntry(thscode: string): TierEntry | null {
  return useSyncExternalStore(
    (listener) => {
      let set = tierEntryListeners.get(thscode);
      if (!set) {
        set = new Set();
        tierEntryListeners.set(thscode, set);
      }
      set.add(listener);
      return () => {
        set.delete(listener);
        if (set.size === 0) tierEntryListeners.delete(thscode);
      };
    },
    () => tierEntries.get(thscode) ?? null,
    () => null,
  );
}

function useFallbackEntry(thscode: string): FallbackEntry {
  return useSyncExternalStore(
    (listener) => {
      let set = fallbackEntryListeners.get(thscode);
      if (!set) {
        set = new Set();
        fallbackEntryListeners.set(thscode, set);
      }
      set.add(listener);
      return () => {
        set.delete(listener);
        if (set.size === 0) fallbackEntryListeners.delete(thscode);
      };
    },
    () => fallbackEntries.get(thscode) ?? EMPTY_FALLBACK_ENTRY,
    () => EMPTY_FALLBACK_ENTRY,
  );
}

// Home-query structural sharing, slice by slice (pass 5 + pass 7,
// 2026-12-18 "盘前简报生成也会有这个问题"):
// a price-job landing rewrites every stock's favLastPrice /
// favChangePct / favUpdatedAt, and opening a detail rewrites
// lastViewedAt — none of those are displayed from the home payload
// (prices come from the Sina store / fallback map; recent order is
// the array order itself), so they are stripped from every
// fingerprint below. The valuation tier joined the stripped set in
// pass 9: badges read the tier store (authoritative writer is the
// ["list-prices"] query), so a home refetch whose only change is a
// tier no longer replaces the lists either.
// Pass 5 kept the whole previous payload only when NOTHING visible
// changed; the moment one slice changed (a new briefing landing),
// the refetch handed App brand-new holdings/groups/recent arrays, so
// every memoized section got new props and the whole page repainted
// behind the briefing card — the same blank-flash the holdings fix
// removed, arriving through the briefing. Now each slice keeps its
// previous identity when its visible content is unchanged: a
// briefing landing replaces only latestBriefing, a tier-badge
// landing only the lists that carry that stock (and inside them,
// unchanged stock objects are reused), a group briefing only that
// group. Optimistic setQueryData updates flow through here too, so
// an add/remove/rename/sort likewise keeps every untouched slice
// and group at its exact previous identity. When nothing visible
// changed at all, the previous payload identity is kept and — with
// notifyOnChangeProps: ["data"] — the landing renders literally
// nothing.
function stockVisibleFingerprint(s: HomeStock): string {
  return JSON.stringify({
    ...s,
    favLastPrice: null,
    favChangePct: null,
    favUpdatedAt: null,
    lastViewedAt: null,
    valuationTier: null,
    valuationTierSource: null,
  });
}

function shareStockList(
  oldList: HomeStock[],
  newList: HomeStock[],
): HomeStock[] {
  if (
    oldList.length === newList.length &&
    oldList.every(
      (s, i) =>
        stockVisibleFingerprint(s) ===
        stockVisibleFingerprint(newList[i] as HomeStock),
    )
  ) {
    return oldList;
  }
  const oldByCode = new Map(oldList.map((s) => [s.thscode, s]));
  return newList.map((s) => {
    const old = oldByCode.get(s.thscode);
    return old && stockVisibleFingerprint(old) === stockVisibleFingerprint(s)
      ? old
      : s;
  });
}

function groupVisibleFingerprint(g: WatchlistGroup): string {
  // latestBriefing deliberately excluded (pass 13): the group briefing
  // card owns its own query + persisted cache seed, so a group
  // briefing landing must not replace the group slice — under a
  // full-broadcast invalidation the home refetch carried the new
  // briefing in this slice and re-rendered App + GroupPanel behind
  // the card. The seed in the home payload only matters on the very
  // first load, before any sharing happens.
  return JSON.stringify({
    id: g.id,
    name: g.name,
    stocks: g.stocks.map((s) => stockVisibleFingerprint(s)),
  });
}

function shareGroups(
  oldGroups: WatchlistGroup[],
  newGroups: WatchlistGroup[],
): WatchlistGroup[] {
  if (
    oldGroups.length === newGroups.length &&
    oldGroups.every(
      (g, i) =>
        groupVisibleFingerprint(g) ===
        groupVisibleFingerprint(newGroups[i] as WatchlistGroup),
    )
  ) {
    return oldGroups;
  }
  const oldById = new Map(oldGroups.map((g) => [g.id, g]));
  return newGroups.map((g) => {
    const old = oldById.get(g.id);
    if (!old) return g;
    if (groupVisibleFingerprint(old) === groupVisibleFingerprint(g)) {
      return old;
    }
    return {
      ...g,
      stocks: shareStockList(old.stocks, g.stocks),
      // Keep the previous seed (pass 13, see groupVisibleFingerprint).
      latestBriefing: old.latestBriefing,
    };
  });
}

function shareHomeData(oldData: unknown, newData: unknown): unknown {
  const oldHome = oldData as Home | undefined;
  const newHome = newData as Home;
  if (!oldHome) return newHome;
  rememberListPrices([
    ...newHome.holdings,
    ...newHome.favorites,
    ...newHome.recent,
    ...newHome.groups.flatMap((g) => g.stocks),
  ]);
  const holdings = shareStockList(oldHome.holdings, newHome.holdings);
  const favorites = shareStockList(oldHome.favorites, newHome.favorites);
  const recent = shareStockList(oldHome.recent, newHome.recent);
  const groups = shareGroups(oldHome.groups, newHome.groups);
  // Pass 13 （盘前简报生成数据后还是会刷新一下， on 防闪12): the briefing
  // slices are stripped from home identity entirely. saveBriefing
  // invalidates only ["briefing"], but the background-task completion
  // broadcast can still refetch every open query; that home refetch
  // carried the new latestBriefing + briefingCount, replaced
  // home.data identity and re-rendered the whole App tree in the same
  // moment the card swapped text. The card's own query is
  // authoritative after first load and its persisted cache seed wins
  // over this payload's seed on remount, so keeping the previous
  // briefing seed here loses nothing and makes a briefing landing
  // render literally nothing outside the card.
  if (
    holdings === oldHome.holdings &&
    favorites === oldHome.favorites &&
    recent === oldHome.recent &&
    groups === oldHome.groups
  ) {
    return oldHome;
  }
  return {
    ...newHome,
    holdings,
    favorites,
    recent,
    groups,
    latestBriefing: oldHome.latestBriefing,
    briefingCount: oldHome.briefingCount,
  };
}

// Sector-board structural sharing (2026-12-18 pass 6, 热门板块刷新
// 还是有问题）: every fetch landing stamps fresh fetchedAt/attemptedAt
// times, so the default deep-equal sharing handed the section a brand
// new board object even when every tile number was identical — the
// whole section re-rendered and the phone repainted it as a flash,
// the same mechanism pass 5 removed from the holdings list. Here a
// group whose visible content (mode, trade date, source, error, tile
// numbers) is unchanged keeps its previous object identity, stamps
// included, so SectorGroup's memo skips it entirely; only a group
// whose numbers actually moved gets a new identity, and inside it
// only the moved tiles repaint. Status/jobId changes still flow
// through (the wrapper is new) so job polling starts and stops.
type SectorBoardsData = ApiResponse<typeof api, "getSectorBoards">;

function sectorGroupFingerprint(group: SectorGroupData): string {
  return JSON.stringify({ ...group, fetchedAt: null, attemptedAt: null });
}

function shareSectorData(oldData: unknown, newData: unknown): unknown {
  const oldBoards = oldData as SectorBoardsData | undefined;
  const newBoards = newData as SectorBoardsData;
  if (!oldBoards || !oldBoards.board || !newBoards.board) return newBoards;
  const aShare =
    sectorGroupFingerprint(oldBoards.board.aShare) ===
    sectorGroupFingerprint(newBoards.board.aShare)
      ? oldBoards.board.aShare
      : newBoards.board.aShare;
  const us =
    sectorGroupFingerprint(oldBoards.board.us) ===
    sectorGroupFingerprint(newBoards.board.us)
      ? oldBoards.board.us
      : newBoards.board.us;
  const board =
    aShare === oldBoards.board.aShare && us === oldBoards.board.us
      ? oldBoards.board
      : { ...newBoards.board, aShare, us };
  if (
    board === oldBoards.board &&
    newBoards.status === oldBoards.status &&
    newBoards.jobId === oldBoards.jobId &&
    newBoards.error === oldBoards.error
  ) {
    return oldBoards;
  }
  return { ...newBoards, board };
}

// 国家队资金 structural sharing (2026-12-23): same rule as the sector
// board — a refetch whose visible numbers did not move (only the
// fetchedAt stamp is fresh) keeps the previous object identity, so
// the card renders nothing at all; a real landing repaints only the
// digit nodes that changed, inside the card's fixed geometry.
function shareNationalTeamData(oldData: unknown, newData: unknown): unknown {
  const oldNt = oldData as NationalTeamData | undefined;
  const newNt = newData as NationalTeamData;
  if (!oldNt?.data || !newNt.data) return newNt;
  const fingerprint = (d: NationalTeamData) =>
    JSON.stringify({ ...d, data: d.data ? { ...d.data, fetchedAt: null } : null });
  return fingerprint(oldNt) === fingerprint(newNt) ? oldNt : newNt;
}

function requestRealtimeRefetch(): Promise<void> {
  return realtimeRefetch?.() ?? Promise.resolve();
}

// True while Sina quotes are the displayed price source. The manual
// 刷新行情 button reads this: with Sina live, a tap only refetches
// Sina (per-cell digit updates, nothing else on the page moves); the
// 同花顺 background job — whose completion invalidates the whole home
// query — runs from the button only when Sina is down and the
// fallback price is what is on screen (2026-12-18 pass 5).
function realtimeIsLive(): boolean {
  return realtimeSourceLabel !== null;
}

// A-share trading hours, Asia/Shanghai: Mon-Fri 9:30-11:30, 13:00-15:00.
// Holidays are not known client-side; on a holiday the quotes simply
// stop moving (and still show the last close), which is harmless.
function isTradingTime(now: Date): boolean {
  const parts = new Intl.DateTimeFormat("en-US", {
    timeZone: "Asia/Shanghai",
    weekday: "short",
    hour: "numeric",
    minute: "numeric",
    hourCycle: "h23",
  }).formatToParts(now);
  const get = (type: string) =>
    parts.find((p) => p.type === type)?.value ?? "";
  const weekday = get("weekday");
  if (weekday === "Sat" || weekday === "Sun") return false;
  const minutes = Number(get("hour")) * 60 + Number(get("minute"));
  return (
    (minutes >= 9 * 60 + 30 && minutes < 11 * 60 + 30) ||
    (minutes >= 13 * 60 && minutes < 15 * 60)
  );
}

function todayShanghai(now: Date): string {
  return new Intl.DateTimeFormat("en-CA", {
    timeZone: "Asia/Shanghai",
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
  }).format(now);
}

// Price + change% cell shared by holdings / watchlist / recent rows.
// Prefers the Sina quote, falls back to the cached 同花顺 price. It
// subscribes to its own stock's realtime entry, so a poll re-renders
// only the cells whose price moved — and only the digit text nodes
// change: no background tint, no transition, nothing else on the row
// repaints. The cell has a fixed width/height and tabular digits, so
// a price gaining/losing a digit never shifts the row layout.
// No fallback props: the cached 同花顺 price lives in the
// fallbackPrices map above, so a price-job landing that only moves
// fallback values re-renders neither this cell nor its row.
const LivePrice = memo(function LivePrice(props: {
  thscode: string;
  pctClassName?: string;
}) {
  const { quote } = useRealtimeEntry(props.thscode);
  const fallback = useFallbackEntry(props.thscode);
  const price = quote?.price ?? fallback.price;
  const changePct = quote?.changePct ?? fallback.changePct;
  return (
    <span className="flex h-11 w-[4.75rem] shrink-0 flex-col justify-center text-right">
      <span className="num block whitespace-nowrap text-base font-semibold leading-6">
        {fmtPrice(price)}
      </span>
      <span
        className={
          props.pctClassName ??
          "num block whitespace-nowrap text-xs leading-4 opacity-70"
        }
        style={{ color: changeColor(changePct) }}
      >
        {fmtPct(changePct)}
      </span>
    </span>
  );
});

// "价格：新浪实时 · 09:44:21（盘中每 4 秒自动刷新）…" source note under
// a list. Only this text node updates when the quote time ticks; the
// time is tabular + nowrap so it cannot jitter the paragraph layout.
const PriceSourceText = memo(function PriceSourceText(props: {
  fallback: string;
  valuationNote?: boolean;
  // Append the freshest fallback stamp from the list-price store
  // (pass 9: the home payload no longer refreshes on price landings,
  // so deriving 更新于 from it would show a stale time).
  showUpdatedAt?: boolean;
}) {
  const sourceLabel = useRealtimeSourceLabel();
  const updatedAt = useFallbackUpdatedAt();
  if (!sourceLabel) {
    return (
      <>
        {props.fallback}
        {props.showUpdatedAt && updatedAt
          ? ` · 更新于 ${fmtDateTime(updatedAt)}`
          : ""}
      </>
    );
  }
  return (
    <>
      价格：<span className="num whitespace-nowrap">{sourceLabel}</span>
      （盘中每 4 秒自动刷新）
      {props.valuationNote ? "，估值与分析由同花顺提供" : ""}
    </>
  );
});

// Headless poller: owns the 4s realtime query so its result never
// re-renders App or the list — it only writes into the realtime store
// above, and subscribed price cells update in place. Outside trading
// hours a single fetch on open shows the latest close; no polling.
const RealtimePoller = memo(function RealtimePoller(props: {
  codesKey: string;
}) {
  const codes = useMemo(
    () => (props.codesKey ? props.codesKey.split(",") : []),
    [props.codesKey],
  );
  const [trading, setTrading] = useState(() => isTradingTime(new Date()));
  useEffect(() => {
    const timer = window.setInterval(
      () => setTrading(isTradingTime(new Date())),
      20 * 1000,
    );
    return () => window.clearInterval(timer);
  }, []);
  const query = useQuery({
    queryKey: ["realtime", props.codesKey],
    queryFn: () => api.getRealtimeQuotes({ thscodes: codes }),
    enabled: codes.length > 0,
    refetchInterval: trading ? 4000 : false,
    refetchOnWindowFocus: false,
    retry: false,
    staleTime: 0,
    // isError included so a failed first fetch still settles the
    // entry auto-refresh decision; this component renders null, so
    // its own re-render paints nothing.
    notifyOnChangeProps: ["data", "isError"],
  });
  useEffect(() => {
    if (query.data) applyRealtimeQuotes(query.data.quotes);
  }, [query.data]);
  useEffect(() => {
    // A failed first fetch is also a settle: Sina is down, so the
    // entry auto-refresh should run the 同花顺 job as before.
    if (query.isError) markRealtimeSettled();
  }, [query.isError]);
  useEffect(() => {
    realtimeRefetch = async () => {
      await query.refetch();
    };
    return () => {
      realtimeRefetch = null;
    };
  });
  return null;
});

// Headless sync for fallback prices + tier badges (pass 9): owns the
// ["list-prices"] query so a background price/valuation landing never
// re-renders App or the lists — savePrices / detail save / analysis
// save invalidate only this key, and the result is written into the
// per-code stores above (authoritative), repainting only the price
// cells / badges that moved. Before this, savePrices invalidated
// ["home"] and the entry auto-refresh landing re-read the whole home
// payload ~a minute after opening （进入页面默认会去刷新持仓列表，
// 刷新完后也会刷新）. staleTime Infinity: refetches happen only on
// those invalidations (plus one mount fetch reconciling anything
// saved while the page was closed; identical content writes nothing
// and notifies nobody).
const ListPricesSync = memo(function ListPricesSync() {
  const query = useQuery({
    queryKey: ["list-prices"],
    queryFn: () => api.getListPrices({}),
    staleTime: Infinity,
    refetchOnWindowFocus: false,
    notifyOnChangeProps: ["data"],
    placeholderData: (previous) => previous,
    structuralSharing: (oldData: unknown, newData: unknown) =>
      JSON.stringify(oldData) === JSON.stringify(newData)
        ? oldData
        : newData,
  });
  useEffect(() => {
    if (query.data) rememberListPrices(query.data.items, true);
  }, [query.data]);
  return null;
});

interface StockRef {
  thscode: string;
  ticker: string;
  name: string;
  exchange: string | null;
  assetType: string;
}

// The current tab / open stock / search state survive a page refresh or
// remount (sessionStorage, 15-minute window) so an operation never dumps
// the user back on the holdings tab. State is only ever restored from
// this device's own session, never from the server.
const UI_STATE_KEY = "ge-gu-ui-v1";
const UI_STATE_MAX_AGE_MS = 15 * 60 * 1000;

interface UiState {
  tab: TabKey;
  selected: StockRef | null;
  input: string;
  searchItems: SearchItem[] | null;
  pickerFor: StockRef | null;
  scrollY: number;
  ts: number;
}

function loadUiState(): UiState | null {
  try {
    const raw = sessionStorage.getItem(UI_STATE_KEY);
    if (!raw) return null;
    const parsed = JSON.parse(raw) as Partial<UiState>;
    if (
      typeof parsed.ts !== "number" ||
      Date.now() - parsed.ts > UI_STATE_MAX_AGE_MS
    ) {
      return null;
    }
    const tab: TabKey =
      parsed.tab === "recent" ||
      (typeof parsed.tab === "number" && parsed.tab > 0)
        ? parsed.tab
        : "holdings";
    const ref = (value: unknown): StockRef | null => {
      if (!value || typeof value !== "object") return null;
      const v = value as Record<string, unknown>;
      if (typeof v.thscode !== "string" || typeof v.name !== "string") {
        return null;
      }
      return {
        thscode: v.thscode,
        ticker: typeof v.ticker === "string" ? v.ticker : v.thscode.slice(0, 6),
        name: v.name,
        exchange: typeof v.exchange === "string" ? v.exchange : null,
        assetType: typeof v.assetType === "string" ? v.assetType : "a-share",
      };
    };
    return {
      tab,
      selected: ref(parsed.selected),
      input: typeof parsed.input === "string" ? parsed.input : "",
      searchItems: Array.isArray(parsed.searchItems)
        ? (parsed.searchItems as SearchItem[])
        : null,
      pickerFor: ref(parsed.pickerFor),
      scrollY: typeof parsed.scrollY === "number" ? parsed.scrollY : 0,
      ts: parsed.ts,
    };
  } catch {
    return null;
  }
}

function saveUiState(state: Omit<UiState, "ts">) {
  try {
    sessionStorage.setItem(
      UI_STATE_KEY,
      JSON.stringify({ ...state, ts: Date.now() }),
    );
  } catch {
    // Storage unavailable (sandboxed frame): in-memory state still works.
  }
}

// Query-cache persistence (2026-12-18 pass 12, 还是会刷新 after
// 防闪11): pass 11 proved the page remounts/reloads outside React
// during the 1-2 minute briefing generation wait (the expanded state
// reset on landing), and persisted only that one flag. A remount
// still repainted the whole page: the React Query cache starts empty,
// so home showed the skeleton, the sector board its skeleton, the
// briefing card re-seeded from a home payload that predated the new
// briefing, and the 生成中 state was gone (button back to 生成一期
// while the job still ran) — together exactly the 页面刷新 the user
// kept seeing, scroll/tab/expanded restoration notwithstanding. Now
// the last home payload, each briefing and the sector board persist
// in localStorage and seed their queries (initialDataUpdatedAt 0, so
// a background refetch still reconciles immediately): a remount
// paints the full previous page in the first frame and only changed
// digits/text update in place. Seeds are this device's own last-seen
// data, versioned by the key prefix and age-capped; writes skip
// unchanged payloads so polling never churns storage.
const QUERY_CACHE_PREFIX = "ge-gu-qc-v1:";
const lastWrittenQueryCache = new Map<string, string>();
// Pass 14 （持仓列表和简报都消失了，然后重新渲染出来， on 防闪13):
// pass 12's seeds lived only in localStorage, and on the phone they
// evidently did not survive whatever remount/reload happens during
// the briefing wait — reproduced in the probe: reload with seeds
// paints holdings+briefing in the first frame, reload without them
// shows the skeleton (both sections gone) until getHome returns,
// exactly the user's report. Storage in the host webview may be
// ephemeral or unavailable, so the seeds now live first in module
// memory (survives any React remount in the same JS context, no
// storage involved), with localStorage + sessionStorage as backups
// for a full reload. A section that has ever been seen can always
// re-seed itself from memory; the skeleton is first-ever-load only.
const retainedQueryData = new Map<string, unknown>();

function readQueryCache<T>(key: string, maxAgeMs: number): T | null {
  const retained = retainedQueryData.get(key);
  if (retained != null) return retained as T;
  for (const storage of [localStorage, sessionStorage]) {
    try {
      const raw = storage.getItem(QUERY_CACHE_PREFIX + key);
      if (!raw) continue;
      const parsed = JSON.parse(raw) as { ts?: unknown; data?: unknown };
      if (
        typeof parsed.ts !== "number" ||
        Date.now() - parsed.ts > maxAgeMs ||
        parsed.data == null
      ) {
        continue;
      }
      retainedQueryData.set(key, parsed.data);
      return parsed.data as T;
    } catch {
      // Storage unavailable: try the next one, then memory only.
    }
  }
  return null;
}

function writeQueryCache(key: string, data: unknown): void {
  // Memory first and unconditionally: this is the copy a remount
  // re-seeds from even when web storage is ephemeral/unavailable.
  retainedQueryData.set(key, data);
  try {
    const serialized = JSON.stringify(data);
    if (lastWrittenQueryCache.get(key) === serialized) return;
    lastWrittenQueryCache.set(key, serialized);
    const payload = JSON.stringify({ ts: Date.now(), data });
    for (const storage of [localStorage, sessionStorage]) {
      try {
        storage.setItem(QUERY_CACHE_PREFIX + key, payload);
      } catch {
        // One storage full/unavailable: the other may still hold it.
      }
    }
  } catch {
    // Unserializable payload: the in-memory copy above still works.
  }
}

// Small inline spinner for operations that truly wait on the network.
// Optimistic operations flip their state immediately and only show this
// as a subtle "saving" hint.
function Spinner({ label }: { label: string }) {
  return (
    <span
      role="status"
      aria-label={label}
      className="inline-block h-3.5 w-3.5 shrink-0 animate-spin rounded-full border-2 border-current border-t-transparent align-[-2px] motion-reduce:animate-none"
    />
  );
}

// ---- page scrolling ----
// The page does not scroll on the document: the SDK root
// ([data-generated-space-root]) is a fixed, overflow:auto container, so
// window.scrollY stays 0 and window.scrollTo is a no-op. Every scroll
// read/write must go through that container (falling back to the
// window if the shell ever scrolls the document instead).
function pageScroller(): HTMLElement | null {
  if (typeof document === "undefined") return null;
  return document.querySelector<HTMLElement>("[data-generated-space-root]");
}

function pageScrollTop(): number {
  return Math.max(window.scrollY, pageScroller()?.scrollTop ?? 0);
}

function scrollPageTo(top: number) {
  const scroller = pageScroller();
  if (scroller) scroller.scrollTop = top;
  window.scrollTo({ top });
}

// ---- scroll-safe taps for stock list rows ----
// Scrolling the holdings / watchlist / recent / search lists sometimes
// ended in a stray click that opened the detail page: a small drag that
// stayed under the browser's own slop, or a tap meant to stop momentum
// scrolling landing on a row. TapButton only fires for a genuine
// in-place tap: the finger must stay within TAP_MOVE_THRESHOLD_PX of
// where it landed, the page must not have scrolled between press and
// release, and a touch that begins while the page is still scrolling
// (tap-to-stop) never counts. Keyboard activation (click detail 0)
// always passes, so accessibility and normal tap sensitivity are
// untouched.
const TAP_MOVE_THRESHOLD_PX = 10;
const TAP_SCROLL_WINDOW_MS = 200;
let lastScrollAt = 0;
let scrollTrackerInstalled = false;

function ensureScrollTracker() {
  if (scrollTrackerInstalled || typeof window === "undefined") return;
  scrollTrackerInstalled = true;
  // Capture so inner scroll containers (the search results list) count
  // as scrolling too, not just the page itself.
  window.addEventListener(
    "scroll",
    () => {
      lastScrollAt = Date.now();
    },
    { passive: true, capture: true },
  );
}

function TapButton(props: {
  ariaLabel: string;
  className?: string;
  style?: CSSProperties;
  disabled?: boolean;
  onTap: () => void;
  children: ReactNode;
}) {
  const pressRef = useRef<{
    x: number;
    y: number;
    scrollY: number;
    duringScroll: boolean;
    cancelled: boolean;
  } | null>(null);
  useEffect(ensureScrollTracker, []);
  return (
    <button
      type="button"
      aria-label={props.ariaLabel}
      disabled={props.disabled}
      style={props.style}
      // pan-y: vertical drags belong to the scroller, so the browser
      // cancels the press instead of delivering it as a tap.
      className={`touch-pan-y select-none ${props.className ?? ""}`}
      onPointerDown={(event: PointerEvent<HTMLButtonElement>) => {
        if (event.pointerType === "mouse" && event.button !== 0) return;
        pressRef.current = {
          x: event.clientX,
          y: event.clientY,
          scrollY: pageScrollTop(),
          duringScroll:
            event.pointerType !== "mouse" &&
            Date.now() - lastScrollAt < TAP_SCROLL_WINDOW_MS,
          cancelled: false,
        };
      }}
      onPointerMove={(event: PointerEvent<HTMLButtonElement>) => {
        const press = pressRef.current;
        if (
          press &&
          Math.hypot(event.clientX - press.x, event.clientY - press.y) >
            TAP_MOVE_THRESHOLD_PX
        ) {
          press.cancelled = true;
        }
      }}
      onPointerCancel={() => {
        if (pressRef.current) pressRef.current.cancelled = true;
      }}
      onClick={(event: MouseEvent<HTMLButtonElement>) => {
        if (event.detail === 0) {
          // Keyboard / assistive activation: never a scroll accident.
          pressRef.current = null;
          props.onTap();
          return;
        }
        const press = pressRef.current;
        pressRef.current = null;
        if (!press) {
          props.onTap();
          return;
        }
        if (press.cancelled || press.duringScroll) return;
        if (
          Math.hypot(event.clientX - press.x, event.clientY - press.y) >
          TAP_MOVE_THRESHOLD_PX
        ) {
          return;
        }
        if (Math.abs(pageScrollTop() - press.scrollY) > 4) return;
        props.onTap();
      }}
    >
      {props.children}
    </button>
  );
}

// ---- swipe-to-delete rows (holdings / watchlist members) ----
// iOS-style: swipe a row left to reveal a red 删除 button; tapping it
// widens the button to 确认移出 for a second confirmation before anything
// is removed. Sensitivity tuning (user: 左滑有的时候不灵敏): the old lock
// (|dx| > 12px and > 1.5×|dy|, with an early vertical lock that killed
// the whole gesture) rejected natural diagonal thumb swipes. Now the row
// locks horizontal at 8px of travel as long as horizontal roughly
// dominates (|dx| >= 0.9×|dy|), and there is no permanent vertical lock:
// a drag that starts diagonal can still turn into a swipe, while a
// clearly vertical drag simply never locks and belongs to the page
// scroller (touch-action: pan-y; the browser cancels the pointer when
// it takes over scrolling). Once locked the row follows the finger 1:1
// (light rubber-band only past the button width). Release is forgiving:
// past one-third of the button width, or a quick flick (recent velocity,
// so a pause before release does not dilute it), snaps open. A pointer
// cancel after a real horizontal drag (browser scroll takeover) is
// judged by position the same way instead of always snapping shut. The
// parent owns which row is open, so only one row is open at a time;
// tapping anywhere outside the open row, tapping the open row itself, or
// scrolling the page closes it (with a short grace after a swipe-open so
// leftover scroll momentum does not instantly re-close it). The delete
// button stays keyboard-focusable (focusing it reveals the row), so
// removal does not require a swipe.
const SWIPE_ACTION_WIDTH = 76;
const SWIPE_CONFIRM_WIDTH = 104;
const SWIPE_LOCK_PX = 8;
const SWIPE_LOCK_RATIO = 0.9;
const SWIPE_OPEN_FRACTION = 1 / 3;
const SWIPE_FLICK_PX = 16;
const SWIPE_FLICK_VELOCITY = 0.25; // px/ms, over the last ~120ms
const SWIPE_SCROLL_CLOSE_GRACE_MS = 500;

function SwipeDeleteRow(props: {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  deleteAriaLabel: string;
  confirmAriaLabel: string;
  onDelete: () => void;
  disabled?: boolean;
  children: ReactNode;
}) {
  const [confirming, setConfirming] = useState(false);
  const [dragOffset, setDragOffset] = useState<number | null>(null);
  // Transform/transition exist only while dragging or animating
  // open/closed. A permanent translateX(0) + transition-transform on
  // every row gave each row its own composited layer; when a data
  // landing repainted the list, all those layers re-rasterised in one
  // frame and the phone webview flashed blank （点刷新行情空白闪一下，
  // scroll position unchanged). At rest the row is plain flow content.
  const [animating, setAnimating] = useState(false);
  const animateTimerRef = useRef<number | undefined>(undefined);
  const startAnimating = useCallback(() => {
    setAnimating(true);
    window.clearTimeout(animateTimerRef.current);
    animateTimerRef.current = window.setTimeout(
      () => setAnimating(false),
      280,
    );
  }, []);
  useEffect(
    () => () => window.clearTimeout(animateTimerRef.current),
    [],
  );
  // Open flips (tap elsewhere, focus, another row opening) animate in
  // the same commit: adjusting state during render puts the
  // transition on the row before the offset changes, where an effect
  // would land a frame late and the row would jump shut.
  const [prevOpen, setPrevOpen] = useState(props.open);
  if (prevOpen !== props.open) {
    setPrevOpen(props.open);
    startAnimating();
  }
  const rowRef = useRef<HTMLLIElement | null>(null);
  const dragRef = useRef<{
    pointerId: number;
    startX: number;
    startY: number;
    startAt: number;
    lastX: number;
    baseOffset: number;
    lock: "none" | "horizontal";
    samples: { x: number; t: number }[];
  } | null>(null);
  const suppressClickUntilRef = useRef(0);
  const swipeOpenedAtRef = useRef(0);
  const actionWidth = confirming ? SWIPE_CONFIRM_WIDTH : SWIPE_ACTION_WIDTH;
  const offset =
    dragOffset ?? (props.open && !props.disabled ? -actionWidth : 0);

  const close = () => {
    setConfirming(false);
    props.onOpenChange(false);
  };

  useEffect(() => {
    if (!props.open) setConfirming(false);
  }, [props.open]);

  // Tap elsewhere or scroll: close the open row.
  useEffect(() => {
    if (!props.open || props.disabled) return;
    const onPointerDown = (event: globalThis.PointerEvent) => {
      if (
        rowRef.current &&
        event.target instanceof Node &&
        !rowRef.current.contains(event.target)
      ) {
        setConfirming(false);
        props.onOpenChange(false);
      }
    };
    const onScroll = () => {
      // Leftover momentum from the scroll the swipe interrupted must not
      // instantly re-close a row the user just swiped open.
      if (Date.now() - swipeOpenedAtRef.current < SWIPE_SCROLL_CLOSE_GRACE_MS)
        return;
      setConfirming(false);
      props.onOpenChange(false);
    };
    document.addEventListener("pointerdown", onPointerDown, true);
    window.addEventListener("scroll", onScroll, {
      passive: true,
      capture: true,
    });
    return () => {
      document.removeEventListener("pointerdown", onPointerDown, true);
      window.removeEventListener("scroll", onScroll, { capture: true });
    };
  }, [props.open, props.disabled, props.onOpenChange]);

  // 1:1 finger follow across the button width; only the overshoot past
  // either end rubber-bands lightly.
  const clampOffset = (raw: number) => {
    if (raw > 0) return Math.min(raw * 0.2, 12);
    if (raw < -actionWidth) {
      return Math.max(-actionWidth + (raw + actionWidth) * 0.3, -actionWidth - 28);
    }
    return raw;
  };

  const endDrag = (event: PointerEvent<HTMLDivElement>, cancelled: boolean) => {
    const drag = dragRef.current;
    if (!drag || drag.pointerId !== event.pointerId) return;
    dragRef.current = null;
    if (drag.lock !== "horizontal") return;
    // The click that follows a swipe must not open the stock detail.
    suppressClickUntilRef.current = Date.now() + 400;
    // Snap open/closed animates even when the open state itself does
    // not change (dragged partway and released back to closed).
    startAnimating();
    setDragOffset(null);
    // A cancel event's coordinates are unreliable (often 0); judge it by
    // the last tracked position, by position only — if the finger had
    // already dragged the row well left before the browser took over,
    // that was a swipe, not a scroll.
    const endX = cancelled ? drag.lastX : event.clientX;
    const dx = endX - drag.startX;
    const now = Date.now();
    // Recent velocity (last ~120ms), so holding still before release
    // does not dilute a flick, and a slow drag is judged by position.
    let velocity = 0;
    if (!cancelled) {
      const oldest = drag.samples.find((s) => now - s.t <= 120);
      if (oldest && now - oldest.t >= 20) {
        velocity = (endX - oldest.x) / (now - oldest.t);
      } else {
        velocity = dx / Math.max(now - drag.startAt, 1);
      }
    }
    const rawOffset = drag.baseOffset + dx;
    const flickLeft = dx <= -SWIPE_FLICK_PX && velocity <= -SWIPE_FLICK_VELOCITY;
    const flickRight = dx >= SWIPE_FLICK_PX && velocity >= SWIPE_FLICK_VELOCITY;
    // Hysteresis around the one-third mark: from closed, dragging past
    // one-third of the button opens; from open, dragging back past
    // one-third (i.e. above two-thirds revealed) closes.
    const openThreshold = props.open
      ? -actionWidth * (1 - SWIPE_OPEN_FRACTION)
      : -actionWidth * SWIPE_OPEN_FRACTION;
    if (!flickRight && (rawOffset <= openThreshold || flickLeft)) {
      swipeOpenedAtRef.current = now;
      props.onOpenChange(true);
    } else {
      close();
    }
  };

  return (
    <li ref={rowRef} className="relative overflow-hidden">
      <button
        type="button"
        aria-label={confirming ? props.confirmAriaLabel : props.deleteAriaLabel}
        disabled={props.disabled}
        onFocus={() => {
          if (!props.disabled) props.onOpenChange(true);
        }}
        onClick={() => {
          if (!confirming) {
            setConfirming(true);
            return;
          }
          close();
          props.onDelete();
        }}
        className="absolute inset-y-0 right-0 flex touch-manipulation items-center justify-center text-[15px] font-medium text-white transition-[width] duration-[240ms] ease-[cubic-bezier(0.22,1,0.36,1)] motion-reduce:transition-none"
        style={{ width: actionWidth, backgroundColor: "#ff3b30" }}
      >
        {confirming ? "确认移出" : "删除"}
      </button>
      <div
        className={`relative z-10 flex touch-pan-y select-none items-center gap-1 bg-[var(--surface)] pr-2 ${
          animating && dragOffset === null
            ? "transition-transform duration-[240ms] ease-[cubic-bezier(0.22,1,0.36,1)] motion-reduce:transition-none"
            : ""
        }`}
        style={{
          // No transform at all at rest (see animating above): a
          // permanent translateX(0) layer per row is what flashed.
          transform:
            offset !== 0 || dragOffset !== null || animating
              ? `translateX(${offset}px)`
              : undefined,
          willChange: dragOffset === null ? undefined : "transform",
          WebkitTouchCallout: "none",
        }}
        onPointerDown={(event: PointerEvent<HTMLDivElement>) => {
          if (props.disabled) return;
          if (event.pointerType === "mouse" && event.button !== 0) return;
          // A new primary pointer means any previous drag is over, even
          // if its pointerup was missed (release outside the row) — a
          // stuck dragRef would make every later swipe dead. Secondary
          // fingers never hijack an in-progress drag.
          if (dragRef.current && !event.isPrimary) return;
          dragRef.current = {
            pointerId: event.pointerId,
            startX: event.clientX,
            startY: event.clientY,
            startAt: Date.now(),
            lastX: event.clientX,
            baseOffset: props.open ? -actionWidth : 0,
            lock: "none",
            samples: [{ x: event.clientX, t: Date.now() }],
          };
        }}
        onPointerMove={(event: PointerEvent<HTMLDivElement>) => {
          const drag = dragRef.current;
          if (!drag || drag.pointerId !== event.pointerId) return;
          const dx = event.clientX - drag.startX;
          const dy = event.clientY - drag.startY;
          drag.lastX = event.clientX;
          const now = Date.now();
          drag.samples.push({ x: event.clientX, t: now });
          while (drag.samples.length > 2 && now - (drag.samples[0]?.t ?? now) > 160) {
            drag.samples.shift();
          }
          if (drag.lock === "none") {
            if (
              Math.abs(dx) >= SWIPE_LOCK_PX &&
              Math.abs(dx) >= Math.abs(dy) * SWIPE_LOCK_RATIO
            ) {
              drag.lock = "horizontal";
              try {
                event.currentTarget.setPointerCapture(event.pointerId);
              } catch {
                // Capture is best-effort; moves on the row still track.
              }
            } else {
              // Not horizontal (yet): no permanent vertical lock, so a
              // diagonal start can still turn into a swipe. A clearly
              // vertical drag never locks; the scroller owns it via
              // touch-action: pan-y and cancels this pointer.
              return;
            }
          }
          setDragOffset(clampOffset(drag.baseOffset + dx));
        }}
        onPointerUp={(event: PointerEvent<HTMLDivElement>) =>
          endDrag(event, false)
        }
        onPointerCancel={(event: PointerEvent<HTMLDivElement>) =>
          endDrag(event, true)
        }
        onClickCapture={(event: MouseEvent<HTMLDivElement>) => {
          if (event.detail === 0) return; // keyboard activation
          if (Date.now() < suppressClickUntilRef.current) {
            // Click trailing a swipe: swallow it, keep the row as-is.
            event.preventDefault();
            event.stopPropagation();
            return;
          }
          if (props.open && !props.disabled) {
            // Tapping the open row closes it instead of opening detail.
            event.preventDefault();
            event.stopPropagation();
            close();
          }
        }}
      >
        {props.children}
      </div>
    </li>
  );
}

// ---- optimistic home-cache updates ----
// Mutations update the cached home data immediately; the server call only
// confirms. On failure the snapshot is restored and home is refetched.

function findCachedStock(home: Home, thscode: string): HomeStock | null {
  return (
    home.holdings.find((s) => s.thscode === thscode) ??
    home.recent.find((s) => s.thscode === thscode) ??
    home.groups.flatMap((g) => g.stocks).find((s) => s.thscode === thscode) ??
    null
  );
}

function stockFromRef(
  home: Home,
  ref: StockRef,
  groupIds: number[],
  isHolding: boolean,
): HomeStock {
  const cached = findCachedStock(home, ref.thscode);
  return {
    thscode: ref.thscode,
    ticker: ref.ticker,
    name: ref.name,
    exchange: ref.exchange,
    assetType: ref.assetType,
    isFavorite: groupIds.length > 0,
    isHolding,
    lastViewedAt: cached?.lastViewedAt ?? null,
    favLastPrice: cached?.favLastPrice ?? null,
    favChangePct: cached?.favChangePct ?? null,
    favUpdatedAt: cached?.favUpdatedAt ?? null,
    groupIds,
    valuationTier: cached?.valuationTier ?? null,
    valuationTierSource: cached?.valuationTierSource ?? null,
  };
}

// Rewrite every copy of one stock (holdings / favorites / recent / group
// lists) so membership flags stay consistent across tabs.
function mapStockEverywhere(
  home: Home,
  thscode: string,
  update: (stock: HomeStock) => HomeStock,
): Home {
  // Identity-preserving: a list/group that does not contain the stock
  // (or whose copy is unchanged) keeps its exact array/object identity,
  // so memoized sections and rows for untouched lists never re-render
  // on an optimistic toggle elsewhere.
  const mapList = (list: HomeStock[]): HomeStock[] => {
    let changed = false;
    const next = list.map((s) => {
      if (s.thscode !== thscode) return s;
      const updated = update(s);
      if (updated !== s) changed = true;
      return updated;
    });
    return changed ? next : list;
  };
  let groupsChanged = false;
  const groups = home.groups.map((g) => {
    const stocks = mapList(g.stocks);
    if (stocks === g.stocks) return g;
    groupsChanged = true;
    return { ...g, stocks };
  });
  return {
    ...home,
    holdings: mapList(home.holdings),
    favorites: mapList(home.favorites),
    recent: mapList(home.recent),
    groups: groupsChanged ? groups : home.groups,
  };
}

// Deep-equal guard for payload state (detail / analysis / search): a
// cache-hit re-read returns a fresh object with identical content, and
// swapping it in re-rendered the whole detail page / search list for
// zero visible change. Keep the previous identity when content matches.
function keepIfSameJson<T>(previous: T | null, next: T): T {
  if (previous === null) return next;
  try {
    return JSON.stringify(previous) === JSON.stringify(next)
      ? previous
      : next;
  } catch {
    return next;
  }
}

// Detail slice sharing (pass 7): a detail re-read after analysis
// generation changes only the recommendation (fresh tier in the
// grading), and a manual refresh often lands identical history /
// financials with a new snapshot. Swapping in a wholly new detail
// object re-rendered every subsection that took `detail` as a prop
// (chart, financials, profile, recommendation) even when their data
// was byte-identical. Reuse each unchanged section object so the
// memoized subsections — which now take section slices, not the
// whole detail — skip unless their own data moved.
function shareDetail(previous: Detail | null, next: Detail): Detail {
  if (!previous || previous.thscode !== next.thscode) return next;
  const share = <T,>(oldSlice: T, newSlice: T): T =>
    JSON.stringify(oldSlice) === JSON.stringify(newSlice)
      ? oldSlice
      : newSlice;
  const shared: Detail = {
    ...next,
    snapshot: share(previous.snapshot, next.snapshot),
    history: share(previous.history, next.history),
    valuation: share(previous.valuation, next.valuation),
    financial: share(previous.financial, next.financial),
    technical: share(previous.technical, next.technical),
    recommendation: share(previous.recommendation, next.recommendation),
  };
  return shared.snapshot === previous.snapshot &&
    shared.history === previous.history &&
    shared.valuation === previous.valuation &&
    shared.financial === previous.financial &&
    shared.technical === previous.technical &&
    shared.recommendation === previous.recommendation &&
    shared.fetchedAt === previous.fetchedAt &&
    shared.fromCache === previous.fromCache
    ? previous
    : shared;
}

export function App() {
  const queryClient = useQueryClient();
  // Restore where the user was (tab, open stock, search) if the page was
  // refreshed or remounted moments ago; a fresh open starts on holdings.
  const [initialUi] = useState<UiState | null>(() => loadUiState());
  const [input, setInput] = useState(initialUi?.input ?? "");
  const [inputError, setInputError] = useState("");
  const [selected, setSelected] = useState<StockRef | null>(
    initialUi?.selected ?? null,
  );
  const [searchItems, setSearchItems] = useState<SearchItem[] | null>(
    initialUi?.searchItems ?? null,
  );
  const [searchNote, setSearchNote] = useState("");
  const [pendingSearch, setPendingSearch] = useState<{ jobId: number; query: string } | null>(null);
  const [detailData, setDetailData] = useState<Detail | null>(null);
  const [detailError, setDetailError] = useState<string | null>(null);
  const [pendingDetail, setPendingDetail] = useState<{ jobId: number; ref: StockRef } | null>(null);
  const [pendingPriceJob, setPendingPriceJob] = useState<number | null>(null);
  const [analysisData, setAnalysisData] = useState<Analysis | null>(null);
  const [analysisError, setAnalysisError] = useState<string | null>(null);
  const [pendingAnalysis, setPendingAnalysis] = useState<{ jobId: number; ref: StockRef } | null>(null);
  const handledJobs = useRef(new Set<number>());
  // Session cache for stale-while-revalidate: reopening a stock viewed
  // this session renders its last detail/analysis instantly while the
  // server cache check / background refresh runs behind it. The server
  // likewise returns its stale cache immediately and refreshes in a
  // background job, so a stock page never waits on 同花顺 to render
  // when any cached copy exists.
  const detailCacheRef = useRef(new Map<string, Detail>());
  const analysisCacheRef = useRef(new Map<string, Analysis>());
  // Which stock is open right now, for dropping late mutation results
  // after a fast switch to another stock.
  const selectedRef = useRef<StockRef | null>(initialUi?.selected ?? null);
  useEffect(() => {
    selectedRef.current = selected;
  }, [selected]);
  const [activeTab, setActiveTab] = useState<TabKey>(
    initialUi?.tab ?? "holdings",
  );
  // In-flight optimistic operations, for subtle saving spinners.
  const [pendingToggles, setPendingToggles] = useState<Set<string>>(
    new Set(),
  );
  const [pendingHoldings, setPendingHoldings] = useState<Set<string>>(
    new Set(),
  );
  const [opError, setOpError] = useState<string | null>(null);
  const priceRecheckArmed = useRef(false);
  const [showCreateGroup, setShowCreateGroup] = useState(false);
  const [newGroupName, setNewGroupName] = useState("");
  const [createGroupError, setCreateGroupError] = useState("");
  const [groupActionError, setGroupActionError] = useState<{
    groupId: number;
    message: string;
  } | null>(null);
  const [pickerFor, setPickerFor] = useState<StockRef | null>(
    initialUi?.pickerFor ?? null,
  );
  const [showGroupSort, setShowGroupSort] = useState(false);
  const [groupSortError, setGroupSortError] = useState<string | null>(null);

  const home = useQuery({
    queryKey: ["home"],
    queryFn: () => api.getHome({}),
    // Seed from this device's last home payload (pass 12): a remount
    // or host reload paints the full page immediately instead of the
    // skeleton, and the stale seed refetches in the background,
    // landing through slice-level structural sharing so only moved
    // slices repaint.
    initialData: () => {
      const cached = readQueryCache<Home>("home", 24 * 60 * 60 * 1000);
      return cached &&
        Array.isArray(cached.holdings) &&
        Array.isArray(cached.groups) &&
        Array.isArray(cached.recent)
        ? cached
        : undefined;
    },
    initialDataUpdatedAt: 0,
    // Refetch on invalidation (background job finished) only. A focus
    // refetch after the stale window re-rendered the whole page (and
    // could swap badges/briefing under the user's eyes) for data the
    // realtime poll already keeps current.
    staleTime: 60 * 1000,
    refetchOnWindowFocus: false,
    // Only data/error/loading flips may re-render App. Without this,
    // every home refetch (manual 刷新行情 job landing, the server
    // broadcast + local invalidation pair, a scheduled briefing save)
    // flipped fetchStatus idle→fetching→idle and re-rendered the
    // whole page twice around the data landing — the "点击刷新也会
    // 刷新页面" flash. Structural sharing keeps unchanged slices
    // (briefing, groups, rows) at the same identity, so a refetch
    // whose content did not change now renders nothing at all.
    notifyOnChangeProps: ["data", "error", "isLoading"],
    // Old content stays on screen through every refetch: an
    // invalidation (price job landing, server broadcast) must never
    // drop data back to undefined and flash the skeleton/blank state
    // over a page the user is already reading.
    placeholderData: (previous) => previous,
    // A refetch that only moved cached fallback prices keeps the old
    // payload identity and renders nothing (see shareHomeData).
    structuralSharing: shareHomeData,
  });
  // Skeleton is a first-load-only surface. Once home data has been
  // seen, no later refetch/eviction may bring it back over content.
  // Pass 14: "seen" includes the retained in-memory seed, and the
  // render below falls back to that retained payload whenever the
  // query itself has no data (evicted/recreated mid-landing), so
  // holdings + briefing can never disappear and reappear — worst
  // case they keep showing the previous payload until the refetch
  // lands in place.
  const homeEverLoadedRef = useRef(retainedQueryData.has("home"));
  if (home.data) homeEverLoadedRef.current = true;
  const homeData =
    home.data ?? (retainedQueryData.get("home") as Home | undefined);
  // Persist the home payload for the next remount's first paint
  // (pass 12). Optimistic temp groups (negative ids) are transient:
  // never write a payload carrying one, or a reload would resurrect
  // a group the server never confirmed.
  useEffect(() => {
    const data = home.data;
    if (!data || data.groups.some((group) => group.id < 0)) return;
    writeQueryCache("home", data);
  }, [home.data]);

  // 新浪实时行情 codes: every stock on screen (holdings + watchlist
  // groups + recent + the open detail). The query itself lives in the
  // headless RealtimePoller so a poll never re-renders App or the list;
  // only price cells whose stock moved update, in place.
  const realtimeCodesKey = useMemo(() => {
    const codes = new Set<string>();
    for (const s of homeData?.holdings ?? []) codes.add(s.thscode);
    for (const g of homeData?.groups ?? [])
      for (const s of g.stocks) codes.add(s.thscode);
    for (const s of homeData?.recent ?? []) codes.add(s.thscode);
    if (selected) codes.add(selected.thscode);
    return [...codes].join(",");
  }, [homeData, selected]);

  // Persist the current position so a refresh/remount lands back here,
  // not on the holdings tab. Temporary optimistic group ids (negative)
  // are never persisted.
  const scrollYRef = useRef(initialUi?.scrollY ?? 0);
  // List offset to return to when leaving a stock detail, so back
  // lands where the user tapped instead of jumping to the top.
  const listScrollRef = useRef(0);
  useEffect(() => {
    saveUiState({
      tab: typeof activeTab === "number" && activeTab < 0 ? "holdings" : activeTab,
      selected,
      input,
      searchItems,
      pickerFor,
      scrollY: scrollYRef.current,
    });
  }, [activeTab, selected, input, searchItems, pickerFor]);
  useEffect(() => {
    let timer: number | undefined;
    const onScroll = () => {
      window.clearTimeout(timer);
      timer = window.setTimeout(() => {
        scrollYRef.current = pageScrollTop();
        saveUiState({
          tab:
            typeof activeTab === "number" && activeTab < 0
              ? "holdings"
              : activeTab,
          selected,
          input,
          searchItems,
          pickerFor,
          scrollY: scrollYRef.current,
        });
      }, 250);
    };
    const keepAlive = window.setInterval(() => {
      saveUiState({
        tab:
          typeof activeTab === "number" && activeTab < 0
            ? "holdings"
            : activeTab,
        selected,
        input,
        searchItems,
        pickerFor,
        scrollY: scrollYRef.current,
      });
    }, 60 * 1000);
    window.addEventListener("scroll", onScroll, {
      passive: true,
      capture: true,
    });
    return () => {
      window.clearTimeout(timer);
      window.clearInterval(keepAlive);
      window.removeEventListener("scroll", onScroll, { capture: true });
    };
  }, [activeTab, selected, input, searchItems, pickerFor]);

  // One batched price refresh for holdings + watchlist together (they
  // share the same price columns); the server skips it when everything
  // is fresh and reuses an already-running price job. sinaLive tells
  // the server the displayed prices already come from Sina, so only a
  // stale valuation snapshot justifies starting the job (pass 9).
  const refreshPrices = useMutation({
    meta: SKIP_AUTO_INVALIDATE,
    mutationFn: (args: { force: boolean; sinaLive?: boolean }) =>
      api.refreshPrices({ force: args.force, sinaLive: args.sinaLive ?? false }),
    onSuccess: (data) => {
      if (data.status === "pending" && data.jobId) {
        setPendingPriceJob(data.jobId);
      }
    },
    onError: () => {},
  });
  // Page-entry auto-refresh (pass 9, 进入页面默认会去刷新持仓列表，
  // 刷新完后也会刷新）: this used to fire on mount, and a fallback
  // older than 5 minutes — nearly every entry — started a ~minute
  // 同花顺 job whose landing repainted the page behind the holdings
  // list, even though Sina already supplied the displayed prices.
  // Now the cached home payload renders first, the entry check waits
  // for the first Sina fetch to settle, and with Sina live the server
  // runs the job only for a stale valuation snapshot; the common
  // entry starts nothing, shows no 刷新中…, and has no landing. Sina
  // down (or never settling — no codes, home slow; 6s cap) runs the
  // job as before, and its landing now touches only per-code stores
  // via ["list-prices"], never ["home"].
  const refreshedOnce = useRef(false);
  useEffect(() => {
    if (refreshedOnce.current) return;
    refreshedOnce.current = true;
    let cancelled = false;
    const timer = window.setTimeout(() => markRealtimeSettled(), 6000);
    void whenRealtimeSettled().then(() => {
      window.clearTimeout(timer);
      if (cancelled) return;
      refreshPrices.mutate({ force: false, sinaLive: realtimeIsLive() });
    });
    return () => {
      cancelled = true;
      window.clearTimeout(timer);
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  const priceJob = useQuery({
    queryKey: ["job", pendingPriceJob ?? 0],
    queryFn: () => api.getJob({ jobId: pendingPriceJob as number }),
    enabled: pendingPriceJob !== null,
    refetchInterval: 3000,
    refetchOnWindowFocus: false,
    // Job polls must never re-render App on fetchStatus flips; only
    // the pending→done/failed data transition matters.
    notifyOnChangeProps: ["data"],
  });
  useEffect(() => {
    const job = priceJob.data;
    if (!job || job.status === "pending" || handledJobs.current.has(job.jobId)) return;
    handledJobs.current.add(job.jobId);
    setPendingPriceJob(null);
    // No home invalidation here (pass 5 double landing; pass 9 the
    // landing does not touch ["home"] at all): savePrices broadcasts
    // ["list-prices"], and the per-code stores repaint only moved
    // cells/badges. Refetch that small query once here too in case
    // the broadcast raced the poll — an identical second landing
    // writes nothing and notifies nobody.
    if (job.status === "done") {
      queryClient.invalidateQueries({ queryKey: ["list-prices"] });
    }
    // A stock added while this job was running was not in its batch;
    // check once more so its price fills in without another manual refresh.
    if (job.status === "done" && priceRecheckArmed.current) {
      priceRecheckArmed.current = false;
      refreshPrices.mutate({ force: false, sinaLive: realtimeIsLive() });
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [priceJob.data, queryClient]);

  // After adding a stock, fill in its price in the background. If a price
  // job is already running it will not include the new stock, so arm a
  // single recheck when it finishes.
  function refreshPricesAfterAdd() {
    if (pendingPriceJob !== null) priceRecheckArmed.current = true;
    // With Sina live the new row's price arrives via the realtime
    // codes change; the job then only fills a missing/stale valuation
    // badge. Sina down, it fills the fallback price as before.
    refreshPrices.mutate({ force: false, sinaLive: realtimeIsLive() });
  }

  // Group operations are optimistic: the tab/list updates the moment the
  // user taps, the server call only confirms. No home refetch on success,
  // so the current tab, scroll position and open stock never reset.
  const createGroup = useMutation({
    meta: SKIP_AUTO_INVALIDATE,
    mutationFn: (args: { name: string; tempId: number }) =>
      api.createGroup({ name: args.name }),
    onMutate: (args) => {
      const previous = queryClient.getQueryData<Home>(["home"]);
      const previousTab = activeTab;
      queryClient.setQueryData<Home>(["home"], (old) =>
        old
          ? {
              ...old,
              groups: [
                ...old.groups,
                { id: args.tempId, name: args.name, stocks: [], latestBriefing: null },
              ],
            }
          : old,
      );
      setCreateGroupError("");
      setNewGroupName("");
      setShowCreateGroup(false);
      setSelected(null);
      setActiveTab(args.tempId);
      return { previous, previousTab };
    },
    onSuccess: (data, args) => {
      queryClient.setQueryData<Home>(["home"], (old) =>
        old
          ? {
              ...old,
              groups: old.groups.map((g) =>
                g.id === args.tempId ? { ...g, id: data.id, name: data.name } : g,
              ),
            }
          : old,
      );
      setActiveTab((tab) => (tab === args.tempId ? data.id : tab));
    },
    onError: (error, _args, context) => {
      if (context?.previous) {
        queryClient.setQueryData(["home"], context.previous);
      }
      if (context) setActiveTab(context.previousTab);
      setShowCreateGroup(true);
      setCreateGroupError(
        error instanceof Error ? error.message : String(error),
      );
      queryClient.invalidateQueries({ queryKey: ["home"] });
    },
  });
  const createGroupAndAdd = useMutation({
    meta: SKIP_AUTO_INVALIDATE,
    mutationFn: async (args: { name: string; ref: StockRef; tempId: number }) => {
      const group = await api.createGroup({ name: args.name });
      await api.toggleGroupMember({ groupId: group.id, ...args.ref });
      return group;
    },
    onMutate: (args) => {
      const previous = queryClient.getQueryData<Home>(["home"]);
      queryClient.setQueryData<Home>(["home"], (old) => {
        if (!old) return old;
        const cached = findCachedStock(old, args.ref.thscode);
        const groupIds = [...(cached?.groupIds ?? []), args.tempId];
        const stock = stockFromRef(
          old,
          args.ref,
          groupIds,
          cached?.isHolding ?? false,
        );
        const withFlags = mapStockEverywhere(old, args.ref.thscode, (s) => ({
          ...s,
          groupIds,
          isFavorite: true,
        }));
        return {
          ...withFlags,
          groups: [
            ...withFlags.groups,
            {
              id: args.tempId,
              name: args.name,
              stocks: [stock],
              latestBriefing: null,
            },
          ],
        };
      });
      setCreateGroupError("");
      return { previous };
    },
    onSuccess: (data, args) => {
      // Swap the temporary id for the real one everywhere it appears.
      queryClient.setQueryData<Home>(["home"], (old) => {
        if (!old) return old;
        const swap = (s: HomeStock): HomeStock =>
          s.groupIds.includes(args.tempId)
            ? {
                ...s,
                groupIds: s.groupIds.map((id) =>
                  id === args.tempId ? data.id : id,
                ),
              }
            : s;
        return {
          ...old,
          holdings: old.holdings.map(swap),
          favorites: old.favorites.map(swap),
          recent: old.recent.map(swap),
          groups: old.groups.map((g) => ({
            ...g,
            id: g.id === args.tempId ? data.id : g.id,
            name: g.id === args.tempId ? data.name : g.name,
            stocks: g.stocks.map(swap),
          })),
        };
      });
      setActiveTab((tab) => (tab === args.tempId ? data.id : tab));
      refreshPricesAfterAdd();
    },
    onError: (error, _args, context) => {
      if (context?.previous) {
        queryClient.setQueryData(["home"], context.previous);
      }
      setCreateGroupError(
        error instanceof Error ? error.message : String(error),
      );
      queryClient.invalidateQueries({ queryKey: ["home"] });
    },
  });
  const renameGroup = useMutation({
    meta: SKIP_AUTO_INVALIDATE,
    mutationFn: (args: { groupId: number; name: string }) =>
      api.renameGroup(args),
    onMutate: (args) => {
      const previous = queryClient.getQueryData<Home>(["home"]);
      queryClient.setQueryData<Home>(["home"], (old) =>
        old
          ? {
              ...old,
              groups: old.groups.map((g) =>
                g.id === args.groupId ? { ...g, name: args.name } : g,
              ),
            }
          : old,
      );
      return { previous };
    },
    onSuccess: () => setGroupActionError(null),
    onError: (error, args, context) => {
      if (context?.previous) {
        queryClient.setQueryData(["home"], context.previous);
      }
      setGroupActionError({
        groupId: args.groupId,
        message: error instanceof Error ? error.message : String(error),
      });
      queryClient.invalidateQueries({ queryKey: ["home"] });
    },
  });
  const deleteGroup = useMutation({
    meta: SKIP_AUTO_INVALIDATE,
    mutationFn: (groupId: number) => api.deleteGroup({ groupId }),
    onMutate: (groupId) => {
      const previous = queryClient.getQueryData<Home>(["home"]);
      const previousTab = activeTab;
      queryClient.setQueryData<Home>(["home"], (old) => {
        if (!old) return old;
        const strip = (s: HomeStock): HomeStock => {
          if (!s.groupIds.includes(groupId)) return s;
          const groupIds = s.groupIds.filter((id) => id !== groupId);
          return { ...s, groupIds, isFavorite: groupIds.length > 0 };
        };
        return {
          ...old,
          holdings: old.holdings.map(strip),
          favorites: old.favorites.filter((s) =>
            s.groupIds.some((id) => id !== groupId),
          ).map(strip),
          recent: old.recent.map(strip),
          groups: old.groups
            .filter((g) => g.id !== groupId)
            .map((g) => ({ ...g, stocks: g.stocks.map(strip) })),
        };
      });
      // The group being viewed is gone; holdings is the only sensible tab.
      if (activeTab === groupId) setActiveTab("holdings");
      return { previous, previousTab };
    },
    onSuccess: () => setGroupActionError(null),
    onError: (error, groupId, context) => {
      if (context?.previous) {
        queryClient.setQueryData(["home"], context.previous);
      }
      if (context) setActiveTab(context.previousTab);
      setGroupActionError({
        groupId,
        message: error instanceof Error ? error.message : String(error),
      });
      queryClient.invalidateQueries({ queryKey: ["home"] });
    },
  });
  const toggleGroupMember = useMutation({
    meta: SKIP_AUTO_INVALIDATE,
    mutationFn: (args: { groupId: number; ref: StockRef }) =>
      api.toggleGroupMember({ groupId: args.groupId, ...args.ref }),
    onMutate: (args) => {
      const key = `${args.groupId}:${args.ref.thscode}`;
      setPendingToggles((prev) => new Set(prev).add(key));
      setOpError(null);
      const previous = queryClient.getQueryData<Home>(["home"]);
      let added = false;
      queryClient.setQueryData<Home>(["home"], (old) => {
        if (!old) return old;
        const group = old.groups.find((g) => g.id === args.groupId);
        if (!group) return old;
        const inGroup = group.stocks.some(
          (s) => s.thscode === args.ref.thscode,
        );
        added = !inGroup;
        const cached = findCachedStock(old, args.ref.thscode);
        const groupIds = inGroup
          ? (cached?.groupIds ?? []).filter((id) => id !== args.groupId)
          : [...(cached?.groupIds ?? []), args.groupId];
        const withFlags = mapStockEverywhere(old, args.ref.thscode, (s) => ({
          ...s,
          groupIds,
          isFavorite: groupIds.length > 0,
        }));
        return {
          ...withFlags,
          favorites: inGroup
            ? withFlags.favorites.filter(
                (s) => s.thscode !== args.ref.thscode || groupIds.length > 0,
              )
            : withFlags.favorites.some((s) => s.thscode === args.ref.thscode)
              ? withFlags.favorites
              : [
                  ...withFlags.favorites,
                  stockFromRef(
                    old,
                    args.ref,
                    groupIds,
                    cached?.isHolding ?? false,
                  ),
                ],
          groups: withFlags.groups.map((g) =>
            g.id !== args.groupId
              ? g
              : {
                  ...g,
                  stocks: inGroup
                    ? g.stocks.filter((s) => s.thscode !== args.ref.thscode)
                    : [
                        ...g.stocks,
                        stockFromRef(
                          old,
                          args.ref,
                          groupIds,
                          cached?.isHolding ?? false,
                        ),
                      ],
                },
          ),
        };
      });
      return { previous, added };
    },
    onSuccess: (data) => {
      if (data.inGroup) refreshPricesAfterAdd();
    },
    onError: (error, args, context) => {
      if (context?.previous) {
        queryClient.setQueryData(["home"], context.previous);
      }
      const message = error instanceof Error ? error.message : String(error);
      setGroupActionError({ groupId: args.groupId, message });
      setOpError(`自选更新失败：${message}`);
      queryClient.invalidateQueries({ queryKey: ["home"] });
    },
    onSettled: (_data, _error, args) => {
      const key = `${args.groupId}:${args.ref.thscode}`;
      setPendingToggles((prev) => {
        const next = new Set(prev);
        next.delete(key);
        return next;
      });
    },
  });
  // Reordering is optimistic: the home cache is rearranged immediately and
  // the server persists the same order; a failure resyncs from the server.
  const reorderGroups = useMutation({
    meta: SKIP_AUTO_INVALIDATE,
    mutationFn: (groupIds: number[]) => api.reorderGroups({ groupIds }),
    onError: (error) => {
      setGroupSortError(
        `分组排序保存失败：${error instanceof Error ? error.message : String(error)}`,
      );
      queryClient.invalidateQueries({ queryKey: ["home"] });
    },
  });
  const reorderGroupMembers = useMutation({
    meta: SKIP_AUTO_INVALIDATE,
    mutationFn: (args: { groupId: number; thscodes: string[] }) =>
      api.reorderGroupMembers(args),
    onError: (error, args) => {
      setGroupActionError({
        groupId: args.groupId,
        message: `股票排序保存失败：${error instanceof Error ? error.message : String(error)}`,
      });
      queryClient.invalidateQueries({ queryKey: ["home"] });
    },
  });

  const search = useMutation({
    meta: SKIP_AUTO_INVALIDATE,
    mutationFn: (q: string) => api.searchStocks({ q }),
    onSuccess: (data) => {
      if (data.status === "pending" && data.jobId) {
        // Keep the previous results on screen while searching: blanking
        // them collapsed the sticky header and jumped the page.
        setPendingSearch({ jobId: data.jobId, query: data.query });
        setSearchNote(`正在通过同花顺搜索「${data.query}」，稍等片刻…`);
        return;
      }
      if (data.status === "failed") {
        setSearchNote(`搜索失败：${data.error ?? "取数任务失败"}，请重试。`);
        return;
      }
      setSearchItems((prev) => keepIfSameJson(prev, data.items));
      setSearchNote(
        data.items.length === 0
          ? `没有找到与「${data.query}」匹配的 A 股，换个代码或名称试试。`
          : data.fromCache && data.fetchedAt
            ? `共 ${data.items.length} 只 · 搜索结果缓存于 ${fmtDateTime(data.fetchedAt)}`
            : `共 ${data.items.length} 只`,
      );
    },
    onError: (error) => {
      setSearchNote(`搜索失败：${error instanceof Error ? error.message : String(error)}`);
    },
  });

  const searchJob = useQuery({
    queryKey: ["job", pendingSearch?.jobId ?? 0],
    queryFn: () => api.getJob({ jobId: pendingSearch?.jobId as number }),
    enabled: pendingSearch !== null,
    refetchInterval: 3000,
    refetchOnWindowFocus: false,
    // Job polls must never re-render App on fetchStatus flips; only
    // the pending→done/failed data transition matters.
    notifyOnChangeProps: ["data"],
  });
  useEffect(() => {
    const job = searchJob.data;
    if (!job || job.status === "pending" || handledJobs.current.has(job.jobId)) return;
    handledJobs.current.add(job.jobId);
    const query = pendingSearch?.query;
    setPendingSearch(null);
    if (job.status === "failed") {
      setSearchNote(`搜索失败：${job.error ?? "取数任务失败"}，请重试。`);
    } else if (query) {
      search.mutate(query);
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [searchJob.data]);

  const startDetail = useMutation({
    meta: SKIP_AUTO_INVALIDATE,
    mutationFn: (args: { ref: StockRef; force: boolean }) =>
      api.getStockDetail({ ...args.ref, force: args.force }),
    onSuccess: (data, args) => {
      if (data.detail) {
        detailCacheRef.current.set(args.ref.thscode, data.detail);
        // Only paint if this stock is still the open one.
        if (selectedRef.current?.thscode === args.ref.thscode) {
          const detail = data.detail;
          setDetailData((prev) => shareDetail(prev, detail));
        }
      }
      if (data.status === "pending" && data.jobId) {
        setDetailError(null);
        setPendingDetail({ jobId: data.jobId, ref: args.ref });
      } else if (data.status === "failed") {
        setDetailError(data.error ?? "取数任务失败，请重试。");
      } else {
        setDetailError(null);
        // The detail read touched lastViewedAt (recent order) and may
        // have stored a fresh profit growth (preliminary tier), so
        // home is stale — but the user is reading the detail page,
        // and refetching home now lands a whole new payload behind
        // it for zero visible benefit (pass 7 audit: this fired on
        // every detail open, every detail refresh, and again after
        // every analysis generation via its detail re-read). Mark
        // stale without refetching; goHome refetches then, where
        // slice sharing confines the landing to the recent list /
        // the one tier badge that moved.
        queryClient.invalidateQueries({
          queryKey: ["home"],
          refetchType: "none",
        });
      }
    },
    onError: (error) => {
      setDetailError(error instanceof Error ? error.message : String(error));
    },
  });

  const detailJob = useQuery({
    queryKey: ["job", pendingDetail?.jobId ?? 0],
    queryFn: () => api.getJob({ jobId: pendingDetail?.jobId as number }),
    enabled: pendingDetail !== null,
    refetchInterval: 3000,
    refetchOnWindowFocus: false,
    // Job polls must never re-render App on fetchStatus flips; only
    // the pending→done/failed data transition matters.
    notifyOnChangeProps: ["data"],
  });
  useEffect(() => {
    const job = detailJob.data;
    if (!job || job.status === "pending" || handledJobs.current.has(job.jobId)) return;
    handledJobs.current.add(job.jobId);
    const ref = pendingDetail?.ref;
    setPendingDetail(null);
    if (job.status === "failed") {
      setDetailError(job.error ?? "取数任务失败，请点刷新重试。");
    } else if (ref) {
      startDetail.mutate({ ref, force: false });
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [detailJob.data]);

  const startAnalysis = useMutation({
    meta: SKIP_AUTO_INVALIDATE,
    mutationFn: (args: { ref: StockRef; force: boolean }) =>
      api.getAnalysis({ ...args.ref, force: args.force }),
    onSuccess: (data, args) => {
      if (data.analysis) {
        analysisCacheRef.current.set(args.ref.thscode, data.analysis);
        if (selectedRef.current?.thscode === args.ref.thscode) {
          const analysis = data.analysis;
          setAnalysisData((prev) => keepIfSameJson(prev, analysis));
        }
      }
      if (data.status === "pending" && data.jobId) {
        setAnalysisError(null);
        setPendingAnalysis({ jobId: data.jobId, ref: args.ref });
      } else if (data.status === "failed") {
        setAnalysisError(data.error ?? "分析生成失败，请重试。");
      } else {
        setAnalysisError(null);
      }
    },
    onError: (error) => {
      setAnalysisError(error instanceof Error ? error.message : String(error));
    },
  });
  const analysisJob = useQuery({
    queryKey: ["job", pendingAnalysis?.jobId ?? 0],
    queryFn: () => api.getJob({ jobId: pendingAnalysis?.jobId as number }),
    enabled: pendingAnalysis !== null,
    refetchInterval: 4000,
    refetchOnWindowFocus: false,
    // Job polls must never re-render App on fetchStatus flips; only
    // the pending→done/failed data transition matters.
    notifyOnChangeProps: ["data"],
  });
  useEffect(() => {
    const job = analysisJob.data;
    if (!job || job.status === "pending" || handledJobs.current.has(job.jobId)) return;
    handledJobs.current.add(job.jobId);
    const ref = pendingAnalysis?.ref;
    setPendingAnalysis(null);
    if (job.status === "failed") {
      setAnalysisError(job.error ?? "分析生成失败，请点重新分析重试。");
    } else if (ref) {
      startAnalysis.mutate({ ref, force: false });
      // Re-read the detail (cache hit) so the 稳健推荐 grading picks up
      // the fresh analysis valuation tier instead of the preliminary one.
      startDetail.mutate({ ref, force: false });
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [analysisJob.data]);
  const analysisLoading = startAnalysis.isPending || pendingAnalysis !== null;

  const detailLoading = startDetail.isPending || pendingDetail !== null;

  const toggleHolding = useMutation({
    meta: SKIP_AUTO_INVALIDATE,
    mutationFn: (ref: StockRef) => api.toggleHolding(ref),
    onMutate: (ref) => {
      setPendingHoldings((prev) => new Set(prev).add(ref.thscode));
      setOpError(null);
      const previous = queryClient.getQueryData<Home>(["home"]);
      queryClient.setQueryData<Home>(["home"], (old) => {
        if (!old) return old;
        const cached = findCachedStock(old, ref.thscode);
        const isHolding = !(cached?.isHolding ?? false);
        const withFlags = mapStockEverywhere(old, ref.thscode, (s) => ({
          ...s,
          isHolding,
        }));
        return {
          ...withFlags,
          holdings: isHolding
            ? [
                ...withFlags.holdings,
                stockFromRef(old, ref, cached?.groupIds ?? [], true),
              ]
            : withFlags.holdings.filter((s) => s.thscode !== ref.thscode),
        };
      });
      return { previous };
    },
    onSuccess: (data) => {
      if (data.isHolding) refreshPricesAfterAdd();
    },
    onError: (error, _ref, context) => {
      if (context?.previous) {
        queryClient.setQueryData(["home"], context.previous);
      }
      setOpError(
        `持仓更新失败：${error instanceof Error ? error.message : String(error)}`,
      );
      queryClient.invalidateQueries({ queryKey: ["home"] });
    },
    onSettled: (_data, _error, ref) => {
      setPendingHoldings((prev) => {
        const next = new Set(prev);
        next.delete(ref.thscode);
        return next;
      });
    },
  });

  const clearRecent = useMutation({
    meta: SKIP_AUTO_INVALIDATE,
    mutationFn: () => api.clearRecent({}),
    onMutate: () => {
      const previous = queryClient.getQueryData<Home>(["home"]);
      queryClient.setQueryData<Home>(["home"], (old) =>
        old ? { ...old, recent: [] } : old,
      );
      return { previous };
    },
    onError: (error, _args, context) => {
      if (context?.previous) {
        queryClient.setQueryData(["home"], context.previous);
      }
      setOpError(
        `清空最近查询失败：${error instanceof Error ? error.message : String(error)}`,
      );
      queryClient.invalidateQueries({ queryKey: ["home"] });
    },
  });

  // If the page was refreshed while a stock was open, reload its detail
  // and analysis so the user lands back on the same stock page.
  const restoredDetailOnce = useRef(false);
  useEffect(() => {
    if (restoredDetailOnce.current) return;
    restoredDetailOnce.current = true;
    if (initialUi?.selected) {
      startDetail.mutate({ ref: initialUi.selected, force: false });
      startAnalysis.mutate({ ref: initialUi.selected, force: false });
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  // Restore scroll position once content is back; abandon if the user
  // starts scrolling themselves first.
  const pendingScrollRestore = useRef(
    initialUi && initialUi.scrollY > 0 ? initialUi.scrollY : null,
  );
  useEffect(() => {
    if (pendingScrollRestore.current === null) return;
    if (!home.data) return;
    if (selected && !detailData && !detailError) return;
    const y = pendingScrollRestore.current;
    pendingScrollRestore.current = null;
    requestAnimationFrame(() => scrollPageTo(y));
  }, [home.data, detailData, detailError, selected]);
  useEffect(() => {
    const cancel = () => {
      pendingScrollRestore.current = null;
    };
    window.addEventListener("touchstart", cancel, { passive: true });
    window.addEventListener("wheel", cancel, { passive: true });
    return () => {
      window.removeEventListener("touchstart", cancel);
      window.removeEventListener("wheel", cancel);
    };
  }, []);

  const groups = homeData?.groups ?? [];
  // Identity-stable derivations: keyed on content, not on home.data
  // identity. A price/briefing refetch replaces home.data but leaves
  // membership, holdings and group names untouched; deriving fresh
  // Map/Set/array identities from it re-rendered the detail page,
  // group picker and search rows on every background update.
  const membershipKey = useMemo(
    () =>
      (homeData?.groups ?? [])
        .map((g) => `${g.id}:${g.stocks.map((st) => st.thscode).join(",")}`)
        .join(";"),
    [homeData],
  );
  const memberGroupIds = useMemo(() => {
    const map = new Map<string, Set<number>>();
    for (const part of membershipKey.split(";")) {
      if (!part) continue;
      const [idText, codesText = ""] = part.split(":");
      const id = Number(idText);
      for (const code of codesText.split(",")) {
        if (!code) continue;
        const set = map.get(code) ?? new Set<number>();
        set.add(id);
        map.set(code, set);
      }
    }
    return map;
  }, [membershipKey]);
  const groupSummariesKey = useMemo(
    () =>
      JSON.stringify(
        (homeData?.groups ?? []).map((g) => [g.id, g.name] as const),
      ),
    [homeData],
  );
  const groupSummaries = useMemo(
    () =>
      (JSON.parse(groupSummariesKey) as [number, string][]).map(
        ([id, name]) => ({ id, name }),
      ),
    [groupSummariesKey],
  );
  const activeGroup =
    typeof activeTab === "number"
      ? (groups.find((g) => g.id === activeTab) ?? null)
      : null;
  const effectiveTab: TabKey =
    typeof activeTab === "number" && !activeGroup && homeData
      ? "holdings"
      : activeTab;
  const holdingCodesKey = useMemo(
    () => (homeData?.holdings ?? []).map((s) => s.thscode).join(","),
    [homeData],
  );
  const holdingCodes = useMemo(
    () => new Set(holdingCodesKey ? holdingCodesKey.split(",") : []),
    [holdingCodesKey],
  );

  function submitSearch(event: FormEvent) {
    event.preventDefault();
    const q = input.trim();
    if (!q) {
      setInputError("先输入股票代码或名称，比如 600519 或 贵州茅台。");
      return;
    }
    setInputError("");
    search.mutate(q);
  }

  const openStock = useCallback((ref: StockRef) => {
    listScrollRef.current = pageScrollTop();
    setSelected(ref);
    // Cache-first: paint the last seen detail/analysis immediately,
    // then let the mutations revalidate behind it (行情先出、分析后到，
    // both start together and render as each lands).
    setDetailData(detailCacheRef.current.get(ref.thscode) ?? null);
    setDetailError(null);
    setPendingDetail(null);
    setSearchItems(null);
    setSearchNote("");
    setPickerFor(null);
    setAnalysisData(analysisCacheRef.current.get(ref.thscode) ?? null);
    setAnalysisError(null);
    setPendingAnalysis(null);
    startDetail.mutate({ ref, force: false });
    startAnalysis.mutate({ ref, force: false });
    scrollPageTo(0);
    // Mutation objects are stable; setters/refs are stable.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  function submitCreateGroup(event: FormEvent) {
    event.preventDefault();
    const name = newGroupName.trim();
    if (!name) {
      setCreateGroupError("先给自选组起个名字，比如「白酒」或「科技」。");
      return;
    }
    createGroup.mutate({ name, tempId: -Date.now() });
  }

  const switchTab = useCallback((tab: TabKey) => {
    setActiveTab(tab);
    setSelected(null);
    setPickerFor(null);
    scrollPageTo(0);
  }, []);
  const selectHomeTab = useCallback(
    (key: string | number) => switchTab(key as TabKey),
    [switchTab],
  );

  // Detail is a full-page switch; going back keeps the tab the user came
  // from (activeTab is untouched while a stock is open) and restores the
  // list offset they tapped from. Deferred a frame so the list has
  // rendered and the offset is not clamped by the shorter detail page.
  function goHome() {
    setSelected(null);
    setPickerFor(null);
    // Pick up anything the detail visit marked stale (recent order,
    // tier badge) now that the lists are on screen again; slice
    // sharing keeps the landing confined to what actually changed.
    if (queryClient.getQueryState(["home"])?.isInvalidated) {
      queryClient.invalidateQueries({ queryKey: ["home"] });
    }
    const y = listScrollRef.current;
    requestAnimationFrame(() => scrollPageTo(y));
  }

  // Stable callbacks for the memoized home sections, so an App
  // re-render (search typing, job polling, a home invalidation that
  // only changed the briefing) does not repaint the holdings list,
  // the briefing card and the sector board with it.
  // The 刷新行情 spinner is driven by a manual tap or a price job
  // that actually started — not by refreshPrices.isPending: the
  // page-entry check is a brief mutation that usually starts no job,
  // and driving the button from it flipped 刷新行情 → 刷新中… →
  // 刷新行情 on every entry (pass 9).
  const [manualRefreshing, setManualRefreshing] = useState(false);
  const refreshListPrices = useCallback(() => {
    // 刷新行情 with Sina live refetches ONLY Sina: the displayed
    // prices update per cell and nothing else on the page is touched
    // — no 同花顺 background job, no home invalidation, no whole-page
    // landing. The 同花顺 job (fallback prices + valuation snapshot)
    // runs from this button only when Sina is down and the fallback
    // is what is displayed (2026-12-18 pass 5: the job landing was
    // the remaining whole-page repaint behind "点刷新行情还是会
    // 刷新"; pass 9 its landing touches only per-code stores).
    if (realtimeIsLive()) {
      setManualRefreshing(true);
      void requestRealtimeRefetch().finally(() =>
        setManualRefreshing(false),
      );
      return;
    }
    setManualRefreshing(true);
    refreshPrices.mutate(
      { force: true },
      { onSettled: () => setManualRefreshing(false) },
    );
    void requestRealtimeRefetch();
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);
  const removeHolding = useCallback((ref: StockRef) => {
    toggleHolding.mutate(ref);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);
  const pickGroupForStock = useCallback((ref: StockRef) => {
    setPickerFor(ref);
  }, []);
  const togglePickerForStock = useCallback(
    (ref: StockRef) =>
      setPickerFor((prev) => (prev?.thscode === ref.thscode ? null : ref)),
    [],
  );
  const toggleHoldingRef = useCallback((ref: StockRef) => {
    toggleHolding.mutate(ref);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);
  const clearRecentList = useCallback(() => {
    clearRecent.mutate();
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);
  const activeGroupId = activeGroup?.id ?? null;
  const removeGroupMember = useCallback(
    (ref: StockRef) => {
      if (activeGroupId !== null) {
        toggleGroupMember.mutate({ groupId: activeGroupId, ref });
      }
    },
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [activeGroupId],
  );
  const renameActiveGroup = useCallback(
    (name: string) => {
      if (activeGroupId !== null) {
        renameGroup.mutate({ groupId: activeGroupId, name });
      }
    },
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [activeGroupId],
  );
  const deleteActiveGroup = useCallback(() => {
    if (activeGroupId !== null) deleteGroup.mutate(activeGroupId);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [activeGroupId]);
  const moveActiveGroupMember = useCallback(
    (thscode: string, direction: -1 | 1) => {
      if (activeGroupId !== null) {
        moveGroupMember(activeGroupId, thscode, direction);
      }
    },
    // moveGroupMember reads the current groups from App state.
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [activeGroupId, groups],
  );
  const togglePickerGroup = useCallback(
    (groupId: number) => {
      if (pickerFor) toggleGroupMember.mutate({ groupId, ref: pickerFor });
    },
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [pickerFor],
  );
  const createGroupAndAddPicker = useCallback(
    (name: string) => {
      if (pickerFor) {
        createGroupAndAdd.mutate({ name, ref: pickerFor, tempId: -Date.now() });
      }
    },
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [pickerFor],
  );
  const closePicker = useCallback(() => setPickerFor(null), []);
  const toggleSelectedGroup = useCallback(
    (groupId: number) => {
      if (selected) toggleGroupMember.mutate({ groupId, ref: selected });
    },
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [selected],
  );
  const createGroupAndAddSelected = useCallback(
    (name: string) => {
      if (selected) {
        createGroupAndAdd.mutate({ name, ref: selected, tempId: -Date.now() });
      }
    },
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [selected],
  );
  const toggleSelectedHolding = useCallback(() => {
    if (selected) toggleHolding.mutate(selected);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [selected]);
  const refreshSelectedAnalysis = useCallback(() => {
    if (selected) startAnalysis.mutate({ ref: selected, force: true });
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [selected]);
  const refreshSelectedDetail = useCallback(() => {
    if (selected) startDetail.mutate({ ref: selected, force: true });
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [selected]);
  const detailErrorObj = useMemo(
    () => (detailError ? new Error(detailError) : null),
    [detailError],
  );

  function moveGroup(groupId: number, direction: -1 | 1) {
    const ids = groups.map((g) => g.id);
    const index = ids.indexOf(groupId);
    const target = index + direction;
    if (index < 0 || target < 0 || target >= ids.length) return;
    const next = [...ids];
    const [moved] = next.splice(index, 1);
    if (moved === undefined) return;
    next.splice(target, 0, moved);
    setGroupSortError(null);
    queryClient.setQueryData<Home>(["home"], (old) =>
      old
        ? {
            ...old,
            groups: next
              .map((id) => old.groups.find((g) => g.id === id))
              .filter((g): g is WatchlistGroup => Boolean(g)),
          }
        : old,
    );
    reorderGroups.mutate(next);
  }

  function moveGroupMember(groupId: number, thscode: string, direction: -1 | 1) {
    const group = groups.find((g) => g.id === groupId);
    if (!group) return;
    const codes = group.stocks.map((s) => s.thscode);
    const index = codes.indexOf(thscode);
    const target = index + direction;
    if (index < 0 || target < 0 || target >= codes.length) return;
    const next = [...codes];
    const [moved] = next.splice(index, 1);
    if (moved === undefined) return;
    next.splice(target, 0, moved);
    queryClient.setQueryData<Home>(["home"], (old) =>
      old
        ? {
            ...old,
            groups: old.groups.map((g) =>
              g.id === groupId
                ? {
                    ...g,
                    stocks: next
                      .map((code) => g.stocks.find((s) => s.thscode === code))
                      .filter((s): s is HomeStock => Boolean(s)),
                  }
                : g,
            ),
          }
        : old,
    );
    reorderGroupMembers.mutate({ groupId, thscodes: next });
  }

  return (
    <div className="min-h-screen bg-[var(--bg)] text-[var(--text)]">
      <RealtimePoller codesKey={realtimeCodesKey} />
      <ListPricesSync />
      {selected ? (
        <header className="sticky top-0 z-20 border-b border-[var(--border)] bg-[var(--bg)] pt-safe">
          <div className="mx-auto flex w-full max-w-3xl items-center justify-between gap-3 px-4 pb-3 pt-3">
            <button
              type="button"
              aria-label="返回主页"
              onClick={goHome}
              className="shrink-0 rounded-full bg-[var(--accent)] px-4 py-2 text-sm font-medium text-[var(--on-accent)]"
            >
              ← 返回主页
            </button>
            <span className="min-w-0 truncate text-sm text-[var(--dim)]">
              {selected.name}{" "}
              <span className="num">{selected.thscode}</span>
            </span>
          </div>
        </header>
      ) : (
      <header className="sticky top-0 z-20 border-b border-[var(--border)] bg-[var(--bg)] pt-safe">
        <div className="mx-auto w-full max-w-3xl px-4 pb-2.5 pt-2.5">
          <form onSubmit={submitSearch} className="flex gap-1.5">
            <input
              {...FIELDS.searchStocks.q}
              aria-label="股票代码或名称"
              value={input}
              onChange={(event) => setInput(event.target.value)}
              placeholder="输入代码或名称，如 600519 / 贵州茅台"
              className="min-w-0 flex-1 rounded-lg border border-[var(--border)] bg-[var(--surface)] px-3 py-2 text-[15px] leading-5 outline-none placeholder:text-[var(--dim)] focus:border-[var(--accent)]"
            />
            <button
              type="submit"
              disabled={search.isPending || pendingSearch !== null}
              className="flex w-[5.75rem] shrink-0 items-center justify-center rounded-lg bg-[var(--accent)] px-2 py-2 text-sm font-medium leading-5 text-[var(--on-accent)] disabled:opacity-60"
            >
              {search.isPending || pendingSearch ? (
                <span className="flex items-center gap-1.5 whitespace-nowrap">
                  <Spinner label="搜索中" /> 搜索中…
                </span>
              ) : (
                "搜索"
              )}
            </button>
          </form>
          {/* One reserved status line: the note appearing/disappearing
              used to grow/shrink the sticky header and jump the whole
              page under it. Fixed height, single line, always present. */}
          <p
            role={inputError ? "alert" : "status"}
            className="flex h-[22px] items-center gap-1.5 overflow-hidden pt-1 text-[13px] leading-[18px]"
            style={{ color: inputError ? "var(--up)" : "var(--dim)" }}
          >
            {!inputError && (search.isPending || pendingSearch) && (
              <Spinner label="搜索中" />
            )}
            <span className="truncate">{inputError || searchNote}</span>
          </p>
          {searchItems && searchItems.length > 0 && (
            <ul className="mt-2 max-h-[55svh] touch-pan-y divide-y divide-[var(--border)] overflow-y-auto rounded-xl border border-[var(--border)] bg-[var(--surface)]">
              {searchItems.map((item) => (
                <SearchRow
                  key={item.thscode}
                  thscode={item.thscode}
                  ticker={item.ticker}
                  name={item.name}
                  exchange={item.exchange}
                  assetType={item.assetType}
                  listDate={item.listDate}
                  inWatchlist={(memberGroupIds.get(item.thscode)?.size ?? 0) > 0}
                  isHolding={holdingCodes.has(item.thscode)}
                  holdingPending={pendingHoldings.has(item.thscode)}
                  onOpen={openStock}
                  onPickGroup={togglePickerForStock}
                  onToggleHolding={toggleHoldingRef}
                />
              ))}
            </ul>
          )}
          <nav
            aria-label="持仓与自选组切换"
            className="mt-2 flex flex-wrap gap-1.5 pb-0.5"
          >
            <TabButton
              compact
              label="持仓"
              active={effectiveTab === "holdings" && !selected}
              tabKey="holdings"
              onSelect={selectHomeTab}
            />
            {groups.map((group) => (
              <TabButton
                compact
                key={group.id}
                label={group.name}
                active={effectiveTab === group.id && !selected}
                tabKey={group.id}
                onSelect={selectHomeTab}
              />
            ))}
            <TabButton
              compact
              label="最近查询"
              active={effectiveTab === "recent" && !selected}
              tabKey="recent"
              onSelect={selectHomeTab}
            />
            <button
              type="button"
              aria-label="新建自选组"
              onClick={() => {
                setShowCreateGroup(true);
                setCreateGroupError("");
                setSelected(null);
              }}
              className="shrink-0 rounded-full border border-dashed border-[var(--border)] bg-[var(--surface)] px-3 py-1.5 text-[13px] leading-[18px] text-[var(--dim)]"
            >
              ＋ 新建自选组
            </button>
            {groups.length >= 2 && (
              <button
                type="button"
                aria-label="调整自选组顺序"
                aria-expanded={showGroupSort}
                onClick={() => {
                  setShowGroupSort(!showGroupSort);
                  setGroupSortError(null);
                }}
                className="shrink-0 rounded-full border border-dashed border-[var(--border)] bg-[var(--surface)] px-3 py-1.5 text-[13px] leading-[18px] text-[var(--dim)]"
              >
                分组排序
              </button>
            )}
          </nav>
        </div>
      </header>
      )}

      <main className="mx-auto w-full max-w-3xl px-4 pb-10">
        {opError && (
          <p
            role="alert"
            className="mt-4 flex items-center justify-between gap-3 rounded-2xl border border-[var(--border)] bg-[var(--surface)] px-4 py-3 text-sm text-[var(--up)]"
          >
            {opError}
            <button
              type="button"
              aria-label="关闭提示"
              onClick={() => setOpError(null)}
              className="shrink-0 text-[var(--dim)]"
            >
              ✕
            </button>
          </p>
        )}
        {showGroupSort && !selected && groups.length >= 2 && (
          <section className="mt-5 rounded-2xl border border-[var(--border)] bg-[var(--surface)] p-4">
            <div className="flex items-baseline justify-between gap-3">
              <h2 className="text-base font-semibold">自选组排序</h2>
              <button
                type="button"
                aria-label="完成自选组排序"
                onClick={() => setShowGroupSort(false)}
                className="shrink-0 rounded-full bg-[var(--accent)] px-4 py-1 text-sm font-medium text-[var(--on-accent)]"
              >
                完成
              </button>
            </div>
            <p className="pt-1 text-sm text-[var(--dim)]">
              点 ↑ ↓ 调整标签顺序，改完自动保存。「持仓」固定在第一个，不参与排序。
            </p>
            <ul className="mt-3 divide-y divide-[var(--border)] rounded-xl border border-[var(--border)]">
              {groups.map((group, index) => (
                <li
                  key={group.id}
                  className="flex items-center justify-between gap-3 px-4 py-3"
                >
                  <span className="min-w-0">
                    <span className="block truncate text-base font-medium">
                      {group.name}
                    </span>
                    <span className="num block text-sm text-[var(--dim)]">
                      {group.stocks.length} 只
                    </span>
                  </span>
                  <span className="flex shrink-0 gap-2">
                    <button
                      type="button"
                      aria-label={`上移自选组 ${group.name}`}
                      disabled={index === 0}
                      onClick={() => moveGroup(group.id, -1)}
                      className="rounded-full border border-[var(--border)] px-4 py-2 text-sm disabled:opacity-35"
                    >
                      ↑ 上移
                    </button>
                    <button
                      type="button"
                      aria-label={`下移自选组 ${group.name}`}
                      disabled={index === groups.length - 1}
                      onClick={() => moveGroup(group.id, 1)}
                      className="rounded-full border border-[var(--border)] px-4 py-2 text-sm disabled:opacity-35"
                    >
                      ↓ 下移
                    </button>
                  </span>
                </li>
              ))}
            </ul>
            {groupSortError && (
              <p role="alert" className="pt-2 text-sm text-[var(--up)]">
                {groupSortError}
              </p>
            )}
          </section>
        )}

        {showCreateGroup && !selected && (
          <form
            onSubmit={submitCreateGroup}
            className="mt-5 rounded-2xl border border-[var(--border)] bg-[var(--surface)] p-4"
          >
            <h2 className="text-base font-semibold">新建自选组</h2>
            <p className="pt-1 text-sm text-[var(--dim)]">
              起个名字，创建后上方会多一个切换标签，组里有自己的简报分析。
            </p>
            <div className="flex gap-2 pt-3">
              <input
                {...FIELDS.createGroup.name}
                aria-label="自选组名称"
                value={newGroupName}
                onChange={(event) => setNewGroupName(event.target.value)}
                placeholder="如 白酒、科技、观察名单"
                className="min-w-0 flex-1 rounded-xl border border-[var(--border)] bg-[var(--surface-alt)] px-4 py-3 text-base outline-none placeholder:text-[var(--dim)] focus:border-[var(--accent)]"
              />
              <button
                type="submit"
                disabled={createGroup.isPending}
                className="w-[5.5rem] shrink-0 whitespace-nowrap rounded-xl bg-[var(--accent)] px-2 py-3 text-base font-medium text-[var(--on-accent)] disabled:opacity-60"
              >
                {createGroup.isPending ? "创建中…" : "创建"}
              </button>
              <button
                type="button"
                aria-label="取消新建自选组"
                onClick={() => setShowCreateGroup(false)}
                className="shrink-0 rounded-xl border border-[var(--border)] px-4 py-3 text-base"
              >
                取消
              </button>
            </div>
            {createGroupError && (
              <p role="alert" className="pt-2 text-sm text-[var(--up)]">
                {createGroupError}
              </p>
            )}
          </form>
        )}

        {pickerFor && !selected && (
          <GroupPicker
            stock={pickerFor}
            groups={groupSummaries}
            memberIds={memberGroupIds.get(pickerFor.thscode) ?? EMPTY_ID_SET}
            error={createGroupError}
            creating={createGroupAndAdd.isPending}
            pendingToggles={pendingToggles}
            onToggle={togglePickerGroup}
            onCreateAndAdd={createGroupAndAddPicker}
            onClose={closePicker}
          />
        )}

        {selected ? (
          <DetailView
            refStock={selected}
            detail={detailData ?? undefined}
            isLoading={detailLoading}
            error={detailErrorObj}
            notice={
              pendingDetail
                ? detailData
                  ? "正在向同花顺重新取数，下方先显示上次的数据…"
                  : undefined
                : detailError && detailData
                  ? `刷新失败：${detailError}，下方是上次的数据。`
                  : undefined
            }
            groups={groupSummaries}
            memberIds={memberGroupIds.get(selected.thscode) ?? EMPTY_ID_SET}
            pickerError={createGroupError}
            creatingGroup={createGroupAndAdd.isPending}
            pendingToggles={pendingToggles}
            holdingPending={pendingHoldings.has(selected.thscode)}
            onToggleGroup={toggleSelectedGroup}
            onCreateGroupAndAdd={createGroupAndAddSelected}
            isHolding={holdingCodes.has(selected.thscode)}
            onToggleHolding={toggleSelectedHolding}
            analysis={analysisData}
            analysisLoading={analysisLoading}
            analysisError={analysisError}
            onRefreshAnalysis={refreshSelectedAnalysis}
            onRefresh={refreshSelectedDetail}
          />
        ) : !homeData && home.isLoading && !homeEverLoadedRef.current ? (
          <HomeSkeleton />
        ) : !homeData && home.error ? (
          <div className="pt-8">
            <p role="alert" className="text-sm leading-relaxed text-[var(--up)]">
              持仓与自选加载失败：{home.error.message}
            </p>
            <button
              type="button"
              aria-label="重试加载持仓与自选"
              onClick={() => home.refetch()}
              className="mt-3 rounded-full border border-[var(--border)] bg-[var(--surface)] px-4 py-1 text-sm"
            >
              重试
            </button>
          </div>
        ) : effectiveTab === "holdings" ? (
          <>
            <section className="pt-5">
              <p className="text-base leading-relaxed text-[var(--dim)]">
                优先盯你的持仓：点开任意一只看 Muse 分析，盘前简报每天更新。也可以搜代码或名称查行情、估值和财报。
              </p>
            </section>
            <HoldingsSection
              holdings={homeData?.holdings ?? EMPTY_STOCKS}
              refreshing={manualRefreshing || pendingPriceJob !== null}
              onRefresh={refreshListPrices}
              onOpen={openStock}
              onRemove={removeHolding}
            />
            <HoldingsBriefingSection
              initialBriefing={homeData?.latestBriefing ?? null}
            />
            <NationalTeamSection />
            <SectorBoardsSection />
          </>
        ) : effectiveTab === "recent" ? (
          <StockList
            title="最近查询"
            emptyText="查过的股票会出现在这里，点一下直接打开。"
            stocks={homeData?.recent ?? EMPTY_STOCKS}
            showPrice
            onOpen={openStock}
            onPickGroup={pickGroupForStock}
            onClear={
              (homeData?.recent.length ?? 0) > 0 ? clearRecentList : undefined
            }
            clearing={clearRecent.isPending}
          />
        ) : activeGroup ? (
          <GroupPanel
            key={activeGroup.id}
            group={activeGroup}
            refreshing={manualRefreshing || pendingPriceJob !== null}
            onRefresh={refreshListPrices}
            onOpen={openStock}
            onRemoveMember={removeGroupMember}
            onRename={renameActiveGroup}
            renaming={renameGroup.isPending}
            onDelete={deleteActiveGroup}
            deleting={deleteGroup.isPending}
            actionError={
              groupActionError?.groupId === activeGroup.id
                ? groupActionError.message
                : null
            }
            onMoveMember={moveActiveGroupMember}
          />
        ) : (
          <p className="pt-6 text-sm text-[var(--dim)]">正在加载自选组…</p>
        )}

        {home.error && homeData && (
          <p role="alert" className="pt-6 text-sm text-[var(--up)]">
            持仓与自选刷新失败：{home.error.message}（上方是上次的数据）
          </p>
        )}

        <footer className="pt-10 text-xs leading-relaxed text-[var(--dim)]">
          列表与详情头部价格为新浪实时行情（盘中每 4 秒刷新，接口异常时回退同花顺缓存），分析、估值与财务数据由同花顺金融数据 API 提供，国家队资金为沪深交易所公布的宽基 ETF
          每日总份额与份额变化估算，美股板块为 Yahoo Finance
          主题/板块 ETF 代理行情，行情可能有延迟。页面内容仅供参考，不构成投资建议。
          <span className="num block pt-1">版本标记 1223-国家队3 · 构建 12-23 19:30</span>
        </footer>
      </main>
    </div>
  );
}

// First-load placeholder shaped like the real holdings tab (intro,
// title, 68px rows, briefing card) so content landing does not jump
// the page. Static blocks only — a pulsing skeleton is itself a
// flicker. Rendered instead of the tab content, never below it: the
// empty states （还没有持仓/还没有简报） must not flash first.
function HomeSkeleton() {
  return (
    <div role="status" aria-label="正在加载持仓与自选">
      <section className="pt-5">
        <p className="text-base leading-relaxed text-[var(--dim)]">
          优先盯你的持仓：点开任意一只看 Muse 分析，盘前简报每天更新。也可以搜代码或名称查行情、估值和财报。
        </p>
      </section>
      <section className="pt-8">
        <div className="flex items-baseline justify-between gap-3">
          <h2 className="text-lg font-semibold">我的持仓</h2>
          <span className="flex items-center gap-1.5 text-sm text-[var(--dim)]">
            <Spinner label="加载中" /> 加载中…
          </span>
        </div>
        <ul className="mt-3 divide-y divide-[var(--border)] overflow-hidden rounded-2xl border border-[var(--border)] bg-[var(--surface)]">
          {[0, 1, 2, 3, 4, 5].map((i) => (
            <li
              key={i}
              className="flex h-[68px] items-center justify-between px-4"
            >
              <span>
                <span className="block h-4 w-24 rounded bg-[var(--surface-alt)]" />
                <span className="mt-2 block h-3 w-16 rounded bg-[var(--surface-alt)]" />
              </span>
              <span>
                <span className="block h-4 w-14 rounded bg-[var(--surface-alt)]" />
                <span className="mt-2 block h-3 w-12 rounded bg-[var(--surface-alt)]" />
              </span>
            </li>
          ))}
        </ul>
        <p className="mt-2 h-4 text-xs text-[var(--dim)]" />
      </section>
      <section className="pt-8">
        <h2 className="text-lg font-semibold">盘前简报</h2>
        <div className="mt-3 h-52 rounded-2xl border border-[var(--border)] bg-[var(--surface)]" />
      </section>
    </div>
  );
}

// Stable empty list so memoized sections do not see a new array
// identity on every App render before home data lands.
const EMPTY_STOCKS: HomeStock[] = [];
const EMPTY_ID_SET: Set<number> = new Set();

function toRef(stock: HomeStock): StockRef {
  return {
    thscode: stock.thscode,
    ticker: stock.ticker,
    name: stock.name,
    exchange: stock.exchange,
    assetType: stock.assetType,
  };
}

// Memoized on primitive props + a stable onSelect(tabKey): an App
// re-render (typing, a background home refetch) must not repaint the
// tab row. Inline onClick closures defeated memo before.
const TabButton = memo(function TabButton(props: {
  label: string;
  active: boolean;
  tabKey: string | number;
  onSelect: (key: string | number) => void;
  // Home 持仓/自选/最近查询 row only; detail tabs keep the roomier size.
  // Compact still clears the 32px min-height tap floor in theme.css.
  compact?: boolean;
}) {
  return (
    <button
      type="button"
      aria-label={`切换到${props.label}`}
      aria-pressed={props.active}
      onClick={() => props.onSelect(props.tabKey)}
      className={
        props.compact
          ? "shrink-0 rounded-full px-3 py-1.5 text-[13px] font-medium leading-[18px]"
          : "shrink-0 rounded-full px-4 py-2 text-sm font-medium"
      }
      style={
        props.active
          ? { background: "var(--accent)", color: "var(--on-accent)" }
          : {
              background: "var(--surface)",
              color: "var(--dim)",
              border: "1px solid var(--border)",
            }
      }
    >
      {props.label}
    </button>
  );
});

// Pick which watchlist groups a stock belongs to; can also create a group
// on the spot and add the stock to it.
const GroupPicker = memo(function GroupPicker(props: {
  stock: StockRef;
  groups: { id: number; name: string }[];
  memberIds: Set<number>;
  error: string;
  creating: boolean;
  pendingToggles: Set<string>;
  onToggle: (groupId: number) => void;
  onCreateAndAdd: (name: string) => void;
  onClose: () => void;
}) {
  const [name, setName] = useState("");
  const [localError, setLocalError] = useState("");
  return (
    <section className="mt-5 rounded-2xl border border-[var(--border)] bg-[var(--surface)] p-4">
      <div className="flex items-baseline justify-between gap-3">
        <h2 className="text-base font-semibold">
          {props.stock.name} 加入自选组
        </h2>
        <button
          type="button"
          aria-label="关闭自选组选择"
          onClick={props.onClose}
          className="shrink-0 text-sm text-[var(--dim)] underline underline-offset-4"
        >
          关闭
        </button>
      </div>
      {props.groups.length === 0 ? (
        <p className="pt-2 text-sm text-[var(--dim)]">
          还没有自选组，在下方新建一个并把 {props.stock.name} 加进去。
        </p>
      ) : (
        <div className="flex flex-wrap gap-2 pt-3">
          {props.groups.map((group) => {
            const inGroup = props.memberIds.has(group.id);
            return (
              <button
                key={group.id}
                type="button"
                aria-label={`${inGroup ? "把" : "把"} ${props.stock.name} ${inGroup ? "移出" : "加入"}自选组 ${group.name}`}
                aria-pressed={inGroup}
                onClick={() => props.onToggle(group.id)}
                className="inline-flex min-w-[5.5rem] items-center justify-center whitespace-nowrap rounded-full px-4 py-2 text-sm font-medium"
                style={
                  inGroup
                    ? { background: "var(--accent)", color: "var(--on-accent)" }
                    : {
                        background: "var(--surface-alt)",
                        color: "var(--text)",
                        border: "1px solid var(--border)",
                      }
                }
              >
                {props.pendingToggles.has(
                  `${group.id}:${props.stock.thscode}`,
                ) ? (
                  <span className="flex items-center gap-1.5">
                    <Spinner label="保存中" />
                    {group.name}
                  </span>
                ) : (
                  <>
                    {inGroup ? "✓ " : "＋ "}
                    {group.name}
                  </>
                )}
              </button>
            );
          })}
        </div>
      )}
      <form
        className="flex gap-2 pt-4"
        onSubmit={(event) => {
          event.preventDefault();
          const trimmed = name.trim();
          if (!trimmed) {
            setLocalError("先给新自选组起个名字。");
            return;
          }
          setLocalError("");
          props.onCreateAndAdd(trimmed);
          setName("");
        }}
      >
        <input
          {...FIELDS.createGroup.name}
          aria-label="新自选组名称"
          value={name}
          onChange={(event) => setName(event.target.value)}
          placeholder="新建自选组并加入，如 白酒"
          className="min-w-0 flex-1 rounded-xl border border-[var(--border)] bg-[var(--surface-alt)] px-4 py-2 text-base outline-none placeholder:text-[var(--dim)] focus:border-[var(--accent)]"
        />
        <button
          type="submit"
          disabled={props.creating}
          className="flex w-[6.5rem] shrink-0 items-center justify-center whitespace-nowrap rounded-xl border border-[var(--border)] px-2 py-2 text-sm disabled:opacity-60"
        >
          {props.creating ? (
            <span className="flex items-center gap-1.5 whitespace-nowrap">
              <Spinner label="创建中" /> 创建中…
            </span>
          ) : (
            "新建并加入"
          )}
        </button>
      </form>
      {(localError || props.error) && (
        <p role="alert" className="pt-2 text-sm text-[var(--up)]">
          {localError || props.error}
        </p>
      )}
    </section>
  );
});

// ---- memoized stock rows ----
// Every list row takes primitive props + stable callbacks, never the
// stock object. A home refetch (scheduled briefing save, membership
// change) replaces stock objects; object-identity props re-rendered
// all rows at once — the whole list repainted and read as a page
// refresh. Now a row re-renders only when its own name changed or its
// tier entry moved (fallback prices and tier badges live in per-code
// stores, not in props — pass 9), and the realtime cell inside still
// updates itself per poll.
interface StockRowProps {
  thscode: string;
  ticker: string;
  name: string;
  exchange: string | null;
  assetType: string;
  tier: HomeStock["valuationTier"];
  tierSource: HomeStock["valuationTierSource"];
}

function rowRef(props: StockRowProps): StockRef {
  return {
    thscode: props.thscode,
    ticker: props.ticker,
    name: props.name,
    exchange: props.exchange,
    assetType: props.assetType,
  };
}

const HoldingsRow = memo(function HoldingsRow(
  props: StockRowProps & {
    open: boolean;
    onOpen: (ref: StockRef) => void;
    onRemove: (ref: StockRef) => void;
    onOpenChange: (thscode: string, open: boolean) => void;
  },
) {
  // Tier from the per-code store (pass 9): a valuation landing
  // re-renders only the row whose tier moved; props are the home
  // seed for the first paint before the store is filled.
  const tierEntry = useTierEntry(props.thscode);
  const tier = tierEntry ? tierEntry.tier : props.tier;
  const tierSource = tierEntry ? tierEntry.source : props.tierSource;
  return (
    <SwipeDeleteRow
      open={props.open}
      onOpenChange={(open) => props.onOpenChange(props.thscode, open)}
      deleteAriaLabel={`移出持仓 ${props.name}`}
      confirmAriaLabel={`确认移出持仓 ${props.name}`}
      onDelete={() => props.onRemove(rowRef(props))}
    >
      <TapButton
        ariaLabel={`查看持仓 ${props.name} ${props.thscode} 的分析${tier ? `，估值${tier}` : ""}`}
        onTap={() => props.onOpen(rowRef(props))}
        className="flex min-h-[68px] min-w-0 flex-1 items-center justify-between gap-3 px-4 py-3 text-left"
      >
        <span className="min-w-0">
          <span className="flex items-center gap-1.5">
            <span className="truncate text-base font-medium">{props.name}</span>
            <ListTierBadge tier={tier} source={tierSource} />
          </span>
          <span className="num block text-sm text-[var(--dim)]">
            {props.thscode}
            {props.assetType === "fund-etf" ? " · ETF" : ""}
          </span>
        </span>
        <LivePrice thscode={props.thscode} />
      </TapButton>
    </SwipeDeleteRow>
  );
});

const GroupMemberRow = memo(function GroupMemberRow(
  props: StockRowProps & {
    groupName: string;
    open: boolean;
    sorting: boolean;
    isFirst: boolean;
    isLast: boolean;
    onOpen: (ref: StockRef) => void;
    onRemove: (ref: StockRef) => void;
    onOpenChange: (thscode: string, open: boolean) => void;
    onMove: (thscode: string, direction: -1 | 1) => void;
  },
) {
  const tierEntry = useTierEntry(props.thscode);
  const tier = tierEntry ? tierEntry.tier : props.tier;
  const tierSource = tierEntry ? tierEntry.source : props.tierSource;
  return (
    <SwipeDeleteRow
      open={props.open}
      onOpenChange={(open) => props.onOpenChange(props.thscode, open)}
      deleteAriaLabel={`把 ${props.name} 移出自选组 ${props.groupName}`}
      confirmAriaLabel={`确认把 ${props.name} 移出自选组 ${props.groupName}`}
      onDelete={() => props.onRemove(rowRef(props))}
      disabled={props.sorting}
    >
      <TapButton
        ariaLabel={`查看 ${props.name} ${props.thscode} 的分析${tier ? `，估值${tier}` : ""}`}
        onTap={() => {
          if (!props.sorting) props.onOpen(rowRef(props));
        }}
        className="flex min-h-[68px] min-w-0 flex-1 items-center justify-between gap-3 px-4 py-3 text-left"
      >
        <span className="min-w-0">
          <span className="flex items-center gap-1.5">
            <span className="truncate text-base font-medium">{props.name}</span>
            <ListTierBadge tier={tier} source={tierSource} />
          </span>
          <span className="num block text-sm text-[var(--dim)]">
            {props.thscode}
            {props.assetType === "fund-etf" ? " · ETF" : ""}
          </span>
        </span>
        <LivePrice thscode={props.thscode} />
      </TapButton>
      {props.sorting && (
        <span className="flex shrink-0 gap-1">
          <TapButton
            ariaLabel={`在自选组 ${props.groupName} 中上移 ${props.name}`}
            disabled={props.isFirst}
            onTap={() => props.onMove(props.thscode, -1)}
            className="rounded-full border border-[var(--border)] px-3 py-2 text-sm disabled:opacity-35"
          >
            ↑
          </TapButton>
          <TapButton
            ariaLabel={`在自选组 ${props.groupName} 中下移 ${props.name}`}
            disabled={props.isLast}
            onTap={() => props.onMove(props.thscode, 1)}
            className="rounded-full border border-[var(--border)] px-3 py-2 text-sm disabled:opacity-35"
          >
            ↓
          </TapButton>
        </span>
      )}
    </SwipeDeleteRow>
  );
});

const RecentRow = memo(function RecentRow(
  props: StockRowProps & {
    inWatchlist: boolean;
    showPrice: boolean;
    onOpen: (ref: StockRef) => void;
    onPickGroup: (ref: StockRef) => void;
  },
) {
  return (
    <li className="flex items-center gap-1 pr-2">
      <TapButton
        ariaLabel={`查看 ${props.name} ${props.thscode}`}
        onTap={() => props.onOpen(rowRef(props))}
        className="flex min-h-[68px] min-w-0 flex-1 items-center justify-between gap-3 px-4 py-3 text-left"
      >
        <span className="min-w-0">
          <span className="block truncate text-base font-medium">
            {props.name}
          </span>
          <span className="num block text-sm text-[var(--dim)]">
            {props.thscode}
          </span>
        </span>
        {props.showPrice && (
          <LivePrice
            thscode={props.thscode}
            pctClassName="num block text-sm"
          />
        )}
      </TapButton>
      <TapButton
        ariaLabel={`选择自选组 ${props.name}`}
        onTap={() => props.onPickGroup(rowRef(props))}
        className="flex w-[4.25rem] shrink-0 items-center justify-center rounded-full border border-[var(--border)] px-2 py-1 text-xs"
        style={{ color: props.inWatchlist ? "var(--gold)" : "var(--dim)" }}
      >
        {props.inWatchlist ? "已自选" : "＋自选"}
      </TapButton>
    </li>
  );
});

const SearchRow = memo(function SearchRow(props: {
  thscode: string;
  ticker: string;
  name: string;
  exchange: string | null;
  assetType: string;
  listDate: string | null;
  inWatchlist: boolean;
  isHolding: boolean;
  holdingPending: boolean;
  onOpen: (ref: StockRef) => void;
  onPickGroup: (ref: StockRef) => void;
  onToggleHolding: (ref: StockRef) => void;
}) {
  const ref: StockRef = {
    thscode: props.thscode,
    ticker: props.ticker,
    name: props.name,
    exchange: props.exchange,
    assetType: props.assetType,
  };
  return (
    <li className="flex items-center gap-1 pr-2">
      <TapButton
        ariaLabel={`查看 ${props.name} ${props.thscode}`}
        onTap={() => props.onOpen(ref)}
        className="flex w-full items-center justify-between gap-3 px-4 py-3 text-left"
      >
        <span className="min-w-0">
          <span className="block truncate text-base font-medium">
            {props.name}
          </span>
          <span className="num block text-sm text-[var(--dim)]">
            {props.thscode}
            {props.assetType === "fund-etf" ? " · ETF" : ""}
            {props.listDate ? ` · 上市 ${props.listDate}` : ""}
          </span>
        </span>
        <span className="shrink-0 text-sm text-[var(--dim)]">
          {exchangeName(props.exchange)}
        </span>
      </TapButton>
      <TapButton
        ariaLabel={`选择自选组 ${props.name}`}
        onTap={() => props.onPickGroup(ref)}
        className="flex w-[4.25rem] shrink-0 items-center justify-center rounded-full border border-[var(--border)] px-2 py-1 text-xs"
        style={{ color: props.inWatchlist ? "var(--gold)" : "var(--dim)" }}
      >
        {props.inWatchlist ? "已自选" : "＋自选"}
      </TapButton>
      <TapButton
        ariaLabel={`${props.isHolding ? "移出持仓" : "加入持仓"} ${props.name}`}
        onTap={() => props.onToggleHolding(ref)}
        className="flex w-[4.25rem] shrink-0 items-center justify-center rounded-full border border-[var(--border)] px-2 py-1 text-xs"
        style={{ color: props.isHolding ? "var(--accent)" : "var(--dim)" }}
      >
        {props.holdingPending ? (
          <Spinner label="保存中" />
        ) : props.isHolding ? (
          "已持仓"
        ) : (
          "＋持仓"
        )}
      </TapButton>
    </li>
  );
});

const GroupPanel = memo(function GroupPanel(props: {
  group: WatchlistGroup;
  refreshing: boolean;
  onRefresh: () => void;
  onOpen: (ref: StockRef) => void;
  onRemoveMember: (ref: StockRef) => void;
  onRename: (name: string) => void;
  renaming: boolean;
  onDelete: () => void;
  deleting: boolean;
  actionError: string | null;
  onMoveMember: (thscode: string, direction: -1 | 1) => void;
}) {
  const { group } = props;
  const [sorting, setSorting] = useState(false);
  const [renaming, setRenaming] = useState(false);
  const [name, setName] = useState(group.name);
  const [nameError, setNameError] = useState("");
  const [confirmDelete, setConfirmDelete] = useState(false);
  // Which member row is swiped open (one at a time).
  const [openSwipeCode, setOpenSwipeCode] = useState<string | null>(null);
  const handleSwipeOpenChange = useCallback(
    (thscode: string, open: boolean) =>
      setOpenSwipeCode(open ? thscode : null),
    [],
  );
  rememberListPrices(group.stocks);
  const groupBriefing = useMemo(
    () =>
      group.latestBriefing
        ? { ...group.latestBriefing, source: "manual" }
        : null,
    [group.latestBriefing],
  );
  return (
    <>
      <section className="pt-6">
        <div className="flex flex-wrap items-baseline justify-between gap-x-3 gap-y-2">
          <h2 className="text-lg font-semibold">
            {group.name}
            <span className="num pl-2 text-sm font-normal text-[var(--dim)]">
              {group.stocks.length} 只
            </span>
          </h2>
          <div className="flex items-center gap-3">
            {group.stocks.length > 0 && (
              <button
                type="button"
                aria-label={`刷新自选组 ${group.name} 行情`}
                disabled={props.refreshing}
                onClick={props.onRefresh}
                className="inline-flex w-16 items-center justify-center whitespace-nowrap text-sm text-[var(--dim)] underline underline-offset-4 disabled:opacity-60"
              >
                {props.refreshing ? (
                  <span className="flex items-center gap-1 whitespace-nowrap">
                    <Spinner label="刷新行情中" /> 刷新中…
                  </span>
                ) : (
                  "刷新行情"
                )}
              </button>
            )}
            {group.stocks.length >= 2 && (
              <button
                type="button"
                aria-label={
                  sorting
                    ? `完成自选组 ${group.name} 股票排序`
                    : `调整自选组 ${group.name} 股票顺序`
                }
                aria-pressed={sorting}
                onClick={() => {
                  setOpenSwipeCode(null);
                  setSorting(!sorting);
                }}
                className="text-sm underline underline-offset-4"
                style={{ color: sorting ? "var(--accent)" : "var(--dim)" }}
              >
                {sorting ? "完成排序" : "排序"}
              </button>
            )}
            <button
              type="button"
              aria-label={`重命名自选组 ${group.name}`}
              onClick={() => {
                setName(group.name);
                setNameError("");
                setRenaming(!renaming);
              }}
              className="text-sm text-[var(--dim)] underline underline-offset-4"
            >
              重命名
            </button>
            <button
              type="button"
              aria-label={`删除自选组 ${group.name}`}
              onClick={() => setConfirmDelete(!confirmDelete)}
              className="text-sm text-[var(--dim)] underline underline-offset-4"
            >
              删除组
            </button>
          </div>
        </div>

        {renaming && (
          <form
            className="flex gap-2 pt-3"
            onSubmit={(event) => {
              event.preventDefault();
              const trimmed = name.trim();
              if (!trimmed) {
                setNameError("组名不能为空。");
                return;
              }
              setNameError("");
              props.onRename(trimmed);
              setRenaming(false);
            }}
          >
            <input
              {...FIELDS.renameGroup.name}
              aria-label="新的自选组名称"
              value={name}
              onChange={(event) => setName(event.target.value)}
              className="min-w-0 flex-1 rounded-xl border border-[var(--border)] bg-[var(--surface)] px-4 py-2 text-base outline-none focus:border-[var(--accent)]"
            />
            <button
              type="submit"
              disabled={props.renaming}
              className="shrink-0 rounded-xl bg-[var(--accent)] px-4 py-2 text-sm font-medium text-[var(--on-accent)] disabled:opacity-60"
            >
              保存
            </button>
            <button
              type="button"
              aria-label="取消重命名"
              onClick={() => setRenaming(false)}
              className="shrink-0 rounded-xl border border-[var(--border)] bg-[var(--surface)] px-4 py-2 text-sm"
            >
              取消
            </button>
          </form>
        )}
        {nameError && (
          <p role="alert" className="pt-2 text-sm text-[var(--up)]">
            {nameError}
          </p>
        )}

        {confirmDelete && (
          <div className="mt-3 rounded-2xl border border-[var(--border)] bg-[var(--surface)] p-4">
            <p className="text-sm leading-relaxed">
              删除自选组「{group.name}」？组里的 {group.stocks.length}{" "}
              只股票会移出本组，该组的简报也会一并删除；股票本身和其他组不受影响。
            </p>
            <div className="flex gap-2 pt-3">
              <button
                type="button"
                aria-label={`确认删除自选组 ${group.name}`}
                disabled={props.deleting}
                onClick={props.onDelete}
                className="w-[5.5rem] whitespace-nowrap rounded-xl bg-[var(--accent)] px-2 py-2 text-sm font-medium text-[var(--on-accent)] disabled:opacity-60"
              >
                {props.deleting ? "删除中…" : "确认删除"}
              </button>
              <button
                type="button"
                aria-label="取消删除自选组"
                onClick={() => setConfirmDelete(false)}
                className="rounded-xl border border-[var(--border)] px-4 py-2 text-sm"
              >
                取消
              </button>
            </div>
          </div>
        )}
        {props.actionError && (
          <p role="alert" className="pt-2 text-sm text-[var(--up)]">
            {props.actionError}
          </p>
        )}

        {group.stocks.length === 0 ? (
          <p className="pt-3 text-sm leading-relaxed text-[var(--dim)]">
            「{group.name}」里还没有股票。在上方搜索股票或 ETF，点「＋自选」选这个组加入；也可以在个股详情页加入。
          </p>
        ) : (
          <ul className="mt-3 divide-y divide-[var(--border)] overflow-hidden rounded-2xl border border-[var(--border)] bg-[var(--surface)]">
            {group.stocks.map((stock, index) => (
              <GroupMemberRow
                key={stock.thscode}
                thscode={stock.thscode}
                ticker={stock.ticker}
                name={stock.name}
                exchange={stock.exchange}
                assetType={stock.assetType}
                tier={stock.valuationTier}
                tierSource={stock.valuationTierSource}
                groupName={group.name}
                open={openSwipeCode === stock.thscode}
                sorting={sorting}
                isFirst={index === 0}
                isLast={index === group.stocks.length - 1}
                onOpen={props.onOpen}
                onRemove={props.onRemoveMember}
                onOpenChange={handleSwipeOpenChange}
                onMove={props.onMoveMember}
              />
            ))}
          </ul>
        )}
        {/* Source line reserves two phone lines / one desktop line:
            realtime label <-> 同花顺 fallback must not rewrap the note
            and push the briefing below it up/down. */}
        <p className="mt-2 min-h-8 text-xs leading-4 text-[var(--dim)] sm:min-h-4">
          <PriceSourceText
            valuationNote
            showUpdatedAt
            fallback="价格：同花顺"
          />
          。
        </p>
        <p className="mt-1 text-xs leading-relaxed text-[var(--dim)]">
          {sorting
            ? "点 ↑ ↓ 调整顺序，改完自动保存，排好点「完成排序」。"
            : "名称旁标签为估值档位（低估/合理/偏高/高估，带「初」为初步判断），点任意一只看六模块分析（战略、业务、财务、护城河、风险、估值）；左滑一行可移出本组。"}
        </p>
      </section>

      <GroupBriefingSection
        groupId={group.id}
        groupName={group.name}
        stockCount={group.stocks.length}
        initialBriefing={groupBriefing}
      />
    </>
  );
});

const HoldingsSection = memo(function HoldingsSection(props: {
  holdings: HomeStock[];
  refreshing: boolean;
  onRefresh: () => void;
  onOpen: (ref: StockRef) => void;
  onRemove: (ref: StockRef) => void;
}) {
  // Which holding row is swiped open (one at a time).
  const [openSwipeCode, setOpenSwipeCode] = useState<string | null>(null);
  const handleSwipeOpenChange = useCallback(
    (thscode: string, open: boolean) =>
      setOpenSwipeCode(open ? thscode : null),
    [],
  );
  rememberListPrices(props.holdings);
  return (
    <section className="pt-8">
      <div className="flex items-baseline justify-between gap-3">
        <h2 className="text-lg font-semibold">
          我的持仓
          {props.holdings.length > 0 && (
            <span className="num pl-2 text-sm font-normal text-[var(--dim)]">
              {props.holdings.length} 只
            </span>
          )}
        </h2>
        {props.holdings.length > 0 && (
          <button
            type="button"
            aria-label="刷新持仓行情"
            disabled={props.refreshing}
            onClick={props.onRefresh}
            className="inline-flex w-16 items-center justify-center whitespace-nowrap text-sm text-[var(--dim)] underline underline-offset-4 disabled:opacity-60"
          >
            {props.refreshing ? (
                  <span className="flex items-center gap-1 whitespace-nowrap">
                    <Spinner label="刷新行情中" /> 刷新中…
                  </span>
                ) : (
                  "刷新行情"
                )}
          </button>
        )}
      </div>
      {props.holdings.length === 0 ? (
        <p className="pt-3 text-sm leading-relaxed text-[var(--dim)]">
          还没有持仓。在上方搜索股票或 ETF，点「＋持仓」加入，盘前简报和分析会优先关注它们。
        </p>
      ) : (
        <ul className="mt-3 divide-y divide-[var(--border)] overflow-hidden rounded-2xl border border-[var(--border)] bg-[var(--surface)]">
          {props.holdings.map((stock) => (
            <HoldingsRow
              key={stock.thscode}
              thscode={stock.thscode}
              ticker={stock.ticker}
              name={stock.name}
              exchange={stock.exchange}
              assetType={stock.assetType}
              tier={stock.valuationTier}
              tierSource={stock.valuationTierSource}
              open={openSwipeCode === stock.thscode}
              onOpen={props.onOpen}
              onRemove={props.onRemove}
              onOpenChange={handleSwipeOpenChange}
            />
          ))}
        </ul>
      )}
      <p className="mt-2 min-h-8 text-xs leading-4 text-[var(--dim)] sm:min-h-4">
        <PriceSourceText
          valuationNote
          showUpdatedAt
          fallback="价格：同花顺"
        />
        。
      </p>
      <p className="mt-1 text-xs leading-relaxed text-[var(--dim)]">
        名称旁标签为估值档位（低估/合理/偏高/高估，带「初」为初步判断，有分析时以分析档位为准）；点任意一只看六模块分析（战略、业务、财务、护城河、风险、估值），搜索可添加新持仓，左滑一行可移出持仓。
      </p>
    </section>
  );
});

// Self-contained briefing card (2026-12-18 pass 8, 点击生成简报数据
// 获取到后还是会刷新）: pass 7 confined the home-payload landing to
// the briefing slice, yet the user still saw a refresh the moment the
// generated briefing arrived. The residuals: (1) the briefing still
// rode the ["home"] query, so its landing replaced home.data identity
// and re-rendered the whole App tree (header, tabs, intro, footer)
// behind the card; (2) the card's height jumped instantly to the new
// summary/body length, shoving the sector board below it in one frame
// (plus scroll-anchor compensation) — a whole-region repaint; (3) the
// 生成中 button/status flip (job poll) and the content swap (server
// broadcast) were two separate landings seconds apart, each repainting
// the card. Now the card owns everything: its own small query
// (["briefing"] / ["group-briefing", id], seeded from the home payload
// so first paint is unchanged, refetched in the background), its own
// generate mutation and job poll. App never re-renders for a briefing;
// holdings/tabs/sector are not even diffed. Generating stays on until
// the new briefing id is actually in the query data, so the button
// flip, status clear, text swap and height change land in ONE frame.
//
// Pass 10 (user on 防闪9: 点击生成简报数据获取到后还是会刷新）: the
// landing path was re-audited end to end. Server side is clean:
// saveBriefing invalidates only ["briefing"] (saveGroupBriefing only
// ["group-briefing", id]) — never home/sector/list-prices — the
// briefing agent task writes nothing else (its snapshot/valuation
// fetches stay inside the task), and the SDK bridge applies the
// broadcast to that one key. What pass 8 added, though, was a 320ms
// height transition on the card: every animation frame re-laid-out
// and repainted everything below the card (the whole sector board +
// footer) in the phone webview, which rasterises that moving region
// as a blank flash — the same whole-page 刷新 the user kept seeing,
// now stretched over a third of a second, with scroll anchoring
// fighting the height change frame by frame. The animation is gone:
// the card takes its new height in the same single frame as the text
// swap, overflow-anchor is off on the scroller (theme.css) so the
// browser never compensates scrollTop, and the landing renders
// BriefingSection exactly once (stable onGenerate, no redundant
// refetch once the new id is in, pending-clear bails on memo).
type BriefingJobResult = {
  status: "pending" | "done" | "failed";
  jobId: number | null;
  error: string | null;
};

function LiveBriefingSection(props: {
  title: string;
  emptyText: string;
  generateLabel?: string;
  expandedStorageKey: string;
  cacheKey: string;
  queryKey: readonly (string | number)[];
  fetchBriefing: () => Promise<{ briefing: Briefing | null }>;
  generate: () => Promise<BriefingJobResult>;
  initialBriefing: Briefing | null;
}) {
  // Seed with the newest briefing this device has seen (pass 12):
  // the home payload's latestBriefing can predate a briefing that
  // landed through this card's own query (saveBriefing never
  // invalidates home), so after a remount the card briefly showed
  // the previous briefing and swapped text again when its refetch
  // landed — a second visible refresh. The persisted card cache
  // wins whenever its id is at least the home seed's.
  const [seedBriefing] = useState<Briefing | null>(() => {
    const cached = readQueryCache<Briefing>(
      props.cacheKey,
      7 * 24 * 60 * 60 * 1000,
    );
    const initial = props.initialBriefing;
    if (
      cached &&
      typeof cached.id === "number" &&
      typeof cached.body === "string" &&
      (!initial || cached.id >= initial.id)
    ) {
      return cached;
    }
    return initial;
  });
  const briefingQuery = useQuery({
    queryKey: props.queryKey,
    queryFn: props.fetchBriefing,
    // Seed from the home payload / card cache (already on screen) but
    // mark it stale so a background refetch reconciles a briefing
    // saved while this card was unmounted; identical content keeps
    // identity below and renders nothing.
    initialData: { briefing: seedBriefing },
    initialDataUpdatedAt: 0,
    staleTime: 60 * 1000,
    refetchOnWindowFocus: false,
    notifyOnChangeProps: ["data"],
    placeholderData: (previous) => previous,
    structuralSharing: (oldData: unknown, newData: unknown) =>
      JSON.stringify(oldData) === JSON.stringify(newData)
        ? oldData
        : newData,
  });
  // Pass 14: never let a seen briefing disappear. If the query is
  // evicted/recreated mid-landing and momentarily has no data, keep
  // rendering the last briefing this card showed (seed included)
  // until the refetch lands in place.
  const briefingFromQuery = briefingQuery.data?.briefing ?? null;
  const lastBriefingRef = useRef<Briefing | null>(seedBriefing);
  if (briefingFromQuery) lastBriefingRef.current = briefingFromQuery;
  const briefing = briefingFromQuery ?? lastBriefingRef.current;
  // Persist each landed briefing for the next remount's seed.
  useEffect(() => {
    if (briefing) writeQueryCache(props.cacheKey, briefing);
  }, [briefing, props.cacheKey]);
  // The pending generation job survives a remount (pass 12): without
  // this, a host reload during the 1-2 minute wait brought the button
  // back to 生成一期 while the job still ran, and the eventual
  // landing arrived with no 生成中 state to clear — part of the
  // refresh feeling. Restoring jobId + start id resumes the poll and
  // the same landing logic as if nothing remounted.
  const jobStorageKey = `${props.expandedStorageKey}:job`;
  const [restoredJob] = useState<{
    jobId: number;
    startId: number | null;
  } | null>(() => {
    try {
      const raw = sessionStorage.getItem(jobStorageKey);
      if (!raw) return null;
      const parsed = JSON.parse(raw) as {
        jobId?: unknown;
        startId?: unknown;
        ts?: unknown;
      };
      if (
        typeof parsed.jobId !== "number" ||
        typeof parsed.ts !== "number" ||
        Date.now() - parsed.ts > 10 * 60 * 1000
      ) {
        return null;
      }
      return {
        jobId: parsed.jobId,
        startId: typeof parsed.startId === "number" ? parsed.startId : null,
      };
    } catch {
      return null;
    }
  });
  const clearPersistedJob = useCallback(() => {
    try {
      sessionStorage.removeItem(jobStorageKey);
    } catch {
      // Storage unavailable: nothing persisted, nothing to clear.
    }
  }, [jobStorageKey]);
  const [pendingJobId, setPendingJobId] = useState<number | null>(
    restoredJob?.jobId ?? null,
  );
  const [error, setError] = useState<string | null>(null);
  // Briefing id on screen when generation started; the landing is
  // "done" only when a different id is in the data, which is what
  // makes the generating flip share the content-swap frame.
  const startBriefingIdRef = useRef<number | null>(
    restoredJob?.startId ?? null,
  );
  const handledJobRef = useRef<number | null>(null);
  const generate = useMutation({
    meta: SKIP_AUTO_INVALIDATE,
    mutationFn: props.generate,
    onSuccess: (data) => {
      if (data.status === "pending" && data.jobId) {
        setError(null);
        setPendingJobId(data.jobId);
        try {
          sessionStorage.setItem(
            jobStorageKey,
            JSON.stringify({
              jobId: data.jobId,
              startId: startBriefingIdRef.current,
              ts: Date.now(),
            }),
          );
        } catch {
          // Storage unavailable: generation still works this visit.
        }
      } else if (data.status === "failed") {
        setError(data.error ?? "简报生成任务启动失败，请重试。");
      }
    },
    onError: (err) =>
      setError(err instanceof Error ? err.message : String(err)),
  });
  // Stable across landings (pass 10): depending on briefing.id gave
  // BriefingSection a new onGenerate identity in the landing frame
  // and again on the pending-clear render, defeating its memo.
  const briefingIdRef = useRef<number | null>(null);
  briefingIdRef.current = briefing?.id ?? null;
  const onGenerate = useCallback(() => {
    startBriefingIdRef.current = briefingIdRef.current;
    generate.mutate();
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);
  const jobQuery = useQuery({
    queryKey: ["job", pendingJobId ?? 0],
    queryFn: () => api.getJob({ jobId: pendingJobId as number }),
    enabled: pendingJobId !== null,
    refetchInterval: 4000,
    refetchOnWindowFocus: false,
    notifyOnChangeProps: ["data"],
  });
  useEffect(() => {
    const job = jobQuery.data;
    if (!job || job.status === "pending" || handledJobRef.current === job.jobId)
      return;
    handledJobRef.current = job.jobId;
    if (job.status === "failed") {
      setPendingJobId(null);
      clearPersistedJob();
      setError(job.error ?? "简报生成失败，请重试。");
      return;
    }
    // Done: the briefing row was written before the job finished, and
    // saveBriefing already broadcast this card's query key, so the new
    // briefing is normally already on screen (the 4s poll trails the
    // broadcast). Refetch only when it is not — the broadcast raced
    // the poll — so the common landing has no second fetch/render
    // cycle seconds later (pass 10). pendingJobId stays set until the
    // new id is in the data, so 生成中… clears in the same frame the
    // text swaps.
    if (
      briefingIdRef.current === null ||
      briefingIdRef.current === startBriefingIdRef.current
    ) {
      void briefingQuery.refetch();
    }
    // Safety valve: never leave the button stuck on 生成中… if the
    // new briefing somehow never arrives.
    const timer = window.setTimeout(() => {
      setPendingJobId(null);
      clearPersistedJob();
    }, 30000);
    return () => window.clearTimeout(timer);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [jobQuery.data]);
  const landed =
    pendingJobId !== null &&
    briefing !== null &&
    briefing.id !== startBriefingIdRef.current;
  useEffect(() => {
    // Cleanup after the landing frame: generating already derived
    // false above, so clearing pending here changes no pixels.
    if (landed) {
      setPendingJobId(null);
      clearPersistedJob();
    }
  }, [landed, clearPersistedJob]);
  const generating =
    generate.isPending || (pendingJobId !== null && !landed);
  return (
    <BriefingSection
      title={props.title}
      briefing={briefing}
      generating={generating}
      error={error}
      onGenerate={onGenerate}
      emptyText={props.emptyText}
      generateLabel={props.generateLabel}
      expandedStorageKey={props.expandedStorageKey}
    />
  );
}

const HoldingsBriefingSection = memo(function HoldingsBriefingSection(props: {
  initialBriefing: Briefing | null;
}) {
  return (
    <LiveBriefingSection
      title="盘前简报"
      emptyText="还没有简报。交易日盘前会定时推送一期到聊天并同步到这里：市场研判、重要资讯、持仓动向三段，没变化的持仓不点名。也可以点「生成一期」现在就生成。"
      expandedStorageKey="ge-gu-briefing-expanded:holdings"
      cacheKey="briefing:holdings"
      queryKey={["briefing"]}
      fetchBriefing={() => api.getBriefing({})}
      generate={() => api.generateBriefing({})}
      initialBriefing={props.initialBriefing}
    />
  );
});

const GroupBriefingSection = memo(function GroupBriefingSection(props: {
  groupId: number;
  groupName: string;
  stockCount: number;
  initialBriefing: Briefing | null;
}) {
  const { groupId } = props;
  return (
    <LiveBriefingSection
      title={`「${props.groupName}」简报分析`}
      generateLabel={`生成「${props.groupName}」简报`}
      emptyText={
        props.stockCount === 0
          ? "组里有股票后，点「生成一期」就能生成针对本组的简报：市场研判、重要资讯、组内动向三段，没变化的股票不点名。"
          : "还没有本组简报。点「生成一期」，按市场研判、重要资讯、组内动向三段梳理隔夜外围和本组股票的重要变化，没变化的不点名。"
      }
      expandedStorageKey={`ge-gu-briefing-expanded:group-${groupId}`}
      cacheKey={`briefing:group-${groupId}`}
      queryKey={["group-briefing", groupId]}
      fetchBriefing={() => api.getGroupBriefing({ groupId })}
      generate={() => api.generateGroupBriefing({ groupId })}
      initialBriefing={props.initialBriefing}
    />
  );
});

const BriefingSection = memo(function BriefingSection(props: {
  title: string;
  briefing: Briefing | null;
  generating: boolean;
  error: string | null;
  onGenerate: () => void;
  emptyText: string;
  generateLabel?: string;
  expandedStorageKey: string;
}) {
  // Expanded state persists per card (pass 11): the user expanded the
  // briefing, tapped 生成一期， and when the new briefing landed the
  // card had collapsed — the component (or the whole page, during the
  // 1-2 minute generation wait) remounted and the useState was lost,
  // which is itself the 页面刷新 he saw. Nothing in this tree remounts
  // the card on a data landing (no key change, no branch flip), so the
  // remount comes from outside React; persisting expanded in
  // localStorage makes the landing — and any reload — keep the card
  // exactly as the user left it, only the text swaps. Other expand
  // states audited: activeTab + scroll + selected already restore
  // from sessionStorage ui-state, detail tab persists per stock;
  // sort/create/picker/swipe modes are transient and correctly reset.
  const [expanded, setExpanded] = useState<boolean>(() => {
    try {
      return localStorage.getItem(props.expandedStorageKey) === "1";
    } catch {
      return false;
    }
  });
  const toggleExpanded = useCallback(() => {
    setExpanded((prev) => {
      const next = !prev;
      try {
        localStorage.setItem(props.expandedStorageKey, next ? "1" : "0");
      } catch {
        // Storage unavailable: in-memory state still works.
      }
      return next;
    });
  }, [props.expandedStorageKey]);
  const briefing = props.briefing;
  // Adaptive summary height (pass 15): pass 13's fixed 6-line summary
  // window stopped landing jumps but left ~3 lines of blank under a
  // typical 3-line summary — the user asked for 自适应. The summary
  // now takes its actual line count (capped, longer scrolls inside).
  // On a landing the wrapper height transitions from the previous
  // summary's height to the new natural height over 240ms, so the
  // content below glides by the line-count difference instead of
  // jumping in the swap frame; the old briefing stays visible until
  // the swap and nothing unmounts. Reduced-motion: instant.
  const summaryWrapRef = useRef<HTMLDivElement | null>(null);
  const [summaryHeight, setSummaryHeight] = useState<number | null>(null);
  const prevSummaryRef = useRef<{ id: number; height: number } | null>(null);
  const briefingId = briefing?.id ?? null;
  const briefingSummary = briefing?.summary ?? null;
  useLayoutEffect(() => {
    const wrap = summaryWrapRef.current;
    if (!wrap || briefingId === null) return;
    const natural = wrap.scrollHeight;
    const prev = prevSummaryRef.current;
    prevSummaryRef.current = { id: briefingId, height: natural };
    if (
      !prev ||
      prev.id === briefingId ||
      Math.abs(prev.height - natural) < 1 ||
      window.matchMedia("(prefers-reduced-motion: reduce)").matches
    ) {
      return;
    }
    // Pin to the old height before paint, then transition to natural.
    setSummaryHeight(prev.height);
    let raf2 = 0;
    const raf1 = requestAnimationFrame(() => {
      raf2 = requestAnimationFrame(() => setSummaryHeight(natural));
    });
    const done = window.setTimeout(() => setSummaryHeight(null), 300);
    return () => {
      cancelAnimationFrame(raf1);
      cancelAnimationFrame(raf2);
      window.clearTimeout(done);
    };
  }, [briefingId, briefingSummary]);
  return (
    <section className="pt-8">
      <div className="flex items-center justify-between gap-3">
        <h2 className="shrink-0 text-lg font-semibold">{props.title}</h2>
        {/* Generating status lives in the header row: as a paragraph
            inside the card it pushed the briefing text down when it
            appeared and back up when it left. */}
        <span
          role={props.error ? "alert" : "status"}
          title={props.error ?? undefined}
          className="min-w-0 flex-1 truncate text-right text-xs"
          style={{ color: props.error ? "var(--up)" : "var(--dim)" }}
        >
          {props.error ??
            (props.generating
              ? "正在取快讯与公告生成，通常一两分钟…"
              : "")}
        </span>
        <button
          type="button"
          aria-label={props.generateLabel ?? "生成一期盘前简报"}
          disabled={props.generating}
          onClick={props.onGenerate}
          className="flex w-[5.75rem] shrink-0 items-center justify-center whitespace-nowrap rounded-full border border-[var(--border)] bg-[var(--surface)] px-2 py-1 text-sm disabled:opacity-60"
        >
          {props.generating ? (
            <span className="flex items-center gap-1.5 whitespace-nowrap">
              <Spinner label="简报生成中" /> 生成中…
            </span>
          ) : (
            "生成一期"
          )}
        </button>
      </div>
      <div className="mt-3 rounded-2xl border border-[var(--border)] bg-[var(--surface)] p-4">
        {/* Error lives in the header status slot above (pass 14): as a
            paragraph here it grew/shrank the card when it appeared or
            cleared on a landing, moving everything below. */}
        {briefing ? (
          <>
            {/* Title stays one truncated line (pass 13) so a wrapping
                title cannot change the card height on landing. The
                summary is adaptive (pass 15): actual line count, no
                reserved blank, capped at 6 lines on phones / 5 wider
                with internal scroll beyond that. */}
            <h3
              className="h-6 truncate text-base font-semibold"
              title={briefing.title}
            >
              {briefing.title}
            </h3>
            <p className="pt-1 text-xs text-[var(--dim)]">
              生成于 {fmtDateTime(briefing.generatedAt)}
              {briefing.source === "scheduled" ? " · 定时推送" : " · 手动生成"}
            </p>
            <div
              ref={summaryWrapRef}
              className="mt-3 overflow-hidden"
              style={
                summaryHeight === null
                  ? undefined
                  : {
                      height: summaryHeight,
                      transition: "height 240ms ease-out",
                    }
              }
            >
              <p className="max-h-[10.5rem] overflow-y-auto overscroll-contain pr-1 text-base leading-relaxed sm:max-h-[8.75rem]">
                {briefing.summary}
              </p>
            </div>
            {expanded && <BriefingBody body={briefing.body} />}
            <button
              type="button"
              aria-label={expanded ? "收起简报全文" : "展开简报全文"}
              onClick={toggleExpanded}
              className="pt-3 text-sm text-[var(--dim)] underline underline-offset-4"
            >
              {expanded ? "收起全文" : "展开全文"}
            </button>
          </>
        ) : (
          // Adaptive like the briefing state (pass 15): natural
          // height, no reserved blank window.
          <p className="text-sm leading-relaxed text-[var(--dim)]">
            {props.generating
              ? "简报生成中，完成后会直接出现在这里。"
              : props.emptyText}
          </p>
        )}
      </div>
    </section>
  );
});

// Briefing body: three sections （市场研判 / 重要资讯 / 持仓动向）; render
// section heading lines bold, keep the rest as readable paragraphs.
const BriefingBody = memo(function BriefingBody({ body }: { body: string }) {
  const lines = body.split("\n");
  return (
    // Bounded internal scroll, adaptive up to the cap (pass 15):
    // a body shorter than the window no longer leaves blank space
    // above 收起全文； a typical long body still caps at 65svh, so a
    // landing while expanded keeps the same height and only the
    // text inside swaps. overscroll-contain keeps the inner scroll
    // from chaining into the page scroller at its ends.
    // 65svh, not 65vh (pass 14): vh tracks the phone browser chrome
    // showing/hiding, so the expanded card resized — and everything
    // below it reflowed — whenever the toolbar state changed around
    // a landing. svh is the stable small-viewport height.
    <div className="mt-3 max-h-[65svh] overflow-y-auto overscroll-contain pr-1 text-base leading-relaxed">
      {lines.map((line, index) => {
        const trimmed = line.trim();
        if (!trimmed) return null;
        const isHeading =
          /^【[^】]+】/.test(trimmed) || /^[一二三四五]、/.test(trimmed);
        return isHeading ? (
          <h4
            key={index}
            className="pt-4 text-base font-semibold first:pt-0"
          >
            {trimmed.replace(/[【】]/g, "")}
          </h4>
        ) : (
          <p key={index} className="pt-2">
            {trimmed}
          </p>
        );
      })}
    </div>
  );
});

// 热门板块涨跌， below the pre-market briefing: A股热门板块涨跌 （同花顺
// 概念/行业指数） / 美股板块涨跌 (Yahoo Finance 主题/板块 ETF 代理）,
// switched with the 大A / 美股 capsule at the top right like the user's
// 市场魔方助手 reference (title left, switch right, selected side
// gold-filled); one group shows at a time in the two-column tile grid
// （图标+板块名+涨跌幅，红涨绿跌 ▲▼), switching is in place (no refetch,
// no scroll jump) and the last choice is remembered on this device.
// During a market's session its group shows today's intraday moves
// (server cache 5 minutes, this query re-checks every 5 minutes while
// intraday); outside the session it shows the last completed close
// （上一交易日 / 隔夜）, and once the cached close is the latest one the
// server serves it with no new fetch until that market next opens or a
// newer close exists — the 刷新 button still forces a fetch. A status
// badge beside the module title states the visible group's session +
// trade date
// （盘中 pulsing green / 午间休市 / 今日收盘 / 上一交易日 grey).
// Opening the page only starts a fetch job when the cache is stale, and
// the previous board stays visible while a refresh runs.
type SectorMarket = "a" | "us";
const SECTOR_MARKET_KEY = "ge-gu-sector-market";

function loadSectorMarket(): SectorMarket {
  try {
    return localStorage.getItem(SECTOR_MARKET_KEY) === "us" ? "us" : "a";
  } catch {
    return "a";
  }
}

// 国家队资金 card (2026-12-23, user request; tabbed fluctuation
// charts added same day at his follow-up 「分tab波动图」; source
// switched to SSE/SZSE daily share disclosures the same day at his
// 「换，先验证交易所直连再改卡片」): daily ETF total-share changes
// for the six broad-base groups, between the briefing and the sector
// board on the holdings tab. Six capsule tabs （沪深300 default),
// each showing that group's daily total-share line chart
// （近3月/近1年/全部， 66/243/all trading days) with the group's
// 总份额/近20日/单日 numbers under it (net subscription when prices
// were available, labeled share change when not); when the history
// series is unavailable the card falls back to the six-row numbers
// list and says so — no curve is ever fabricated. Own query (["national-team-etf"]) so a landing
// never re-renders holdings/briefing/sector; seeded from the
// retained/persisted payload like the sector board, structural
// sharing keeps identity when numbers did not move, and the card
// geometry is fixed (two conclusion lines, tab row, readout row,
// 176px chart, axis, numbers row, reserved note) with a same-shape
// placeholder, so tab switches, first load and every landing swap
// content inside the same box — no height change, no scroll/tab/
// expanded reset (2026-12-18 anti-flash standard). 口径 is stated on
// the card: total shares are all holders combined, never labeled
// 国家队持仓.
const NATIONAL_TEAM_GROUP_NAMES = [
  "沪深300",
  "上证50",
  "中证500",
  "中证1000",
  "创业板",
  "科创50",
] as const;
const NATIONAL_TEAM_PLACEHOLDER: NationalTeamGroup[] =
  NATIONAL_TEAM_GROUP_NAMES.map((name) => ({
    name,
    etfCount: 0,
    totalSharesYi: 0,
    dayFlowYi: null,
    flow20Yi: null,
    dayShareChangeYi: null,
    flow20ShareChangeYi: null,
    historyShares: null,
  }));

type NationalTeamRange = "3m" | "1y" | "all";
const NATIONAL_TEAM_RANGES: {
  key: NationalTeamRange;
  label: string;
  points: number;
}[] = [
  { key: "3m", label: "近3月", points: 66 },
  { key: "1y", label: "近1年", points: 243 },
  { key: "all", label: "全部", points: 0 },
];

// Selected tab/range survive a host remount via module memory (pass
// 14 lesson: localStorage alone may not survive on the phone), with
// localStorage as the across-restart backup. First ever open
// defaults to 沪深300 / 近3月.
let retainedNationalTeamGroup: string | null = null;
let retainedNationalTeamRange: NationalTeamRange | null = null;
function loadNationalTeamGroup(): string {
  if (retainedNationalTeamGroup) return retainedNationalTeamGroup;
  try {
    const saved = localStorage.getItem("ge-gu-national-team-group");
    if (
      saved &&
      (NATIONAL_TEAM_GROUP_NAMES as readonly string[]).includes(saved)
    ) {
      retainedNationalTeamGroup = saved;
      return saved;
    }
  } catch {
    // Storage unavailable: default tab still works for this visit.
  }
  return "沪深300";
}
function loadNationalTeamRange(): NationalTeamRange {
  if (retainedNationalTeamRange) return retainedNationalTeamRange;
  try {
    const saved = localStorage.getItem("ge-gu-national-team-range");
    if (saved === "3m" || saved === "1y" || saved === "all") {
      retainedNationalTeamRange = saved;
      return saved;
    }
  } catch {
    // Storage unavailable: default range still works for this visit.
  }
  return "3m";
}

function fmtYiSigned(value: number): string {
  const sign = value > 0 ? "+" : value < 0 ? "-" : "";
  return `${sign}${Math.abs(value).toLocaleString("en-US", {
    minimumFractionDigits: 1,
    maximumFractionDigits: 1,
  })}`;
}

const NationalTeamRow = memo(function NationalTeamRow(props: {
  name: string;
  etfCount: number | null;
  totalSharesYi: number | null;
  flow20Yi: number | null;
  dayFlowYi: number | null;
  emphasis: boolean;
}) {
  return (
    <div className="grid h-9 grid-cols-[minmax(0,1fr)_4.25rem_4.5rem_4rem] items-center gap-x-1.5 border-t border-[var(--border)]">
      <span
        className={`min-w-0 truncate text-sm ${props.emphasis ? "font-semibold" : ""}`}
      >
        {props.name}
        {props.etfCount !== null && props.etfCount > 0 && (
          <span className="pl-1 text-xs font-normal text-[var(--dim)]">
            {props.etfCount}只
          </span>
        )}
      </span>
      <span className="num text-right text-sm">
        {props.totalSharesYi === null
          ? "--"
          : props.totalSharesYi.toLocaleString("en-US", {
              minimumFractionDigits: 1,
              maximumFractionDigits: 1,
            })}
      </span>
      <span
        className="num text-right text-sm font-medium"
        style={{ color: changeColor(props.flow20Yi) }}
      >
        {props.flow20Yi === null ? "--" : fmtYiSigned(props.flow20Yi)}
      </span>
      <span
        className="num text-right text-sm"
        style={{ color: changeColor(props.dayFlowYi) }}
      >
        {props.dayFlowYi === null ? "--" : fmtYiSigned(props.dayFlowYi)}
      </span>
    </div>
  );
});

function fmtSharesYi(value: number): string {
  return value.toLocaleString("en-US", {
    minimumFractionDigits: 1,
    maximumFractionDigits: 1,
  });
}

type NationalTeamPoint = { date: string; value: number };

// One group's total-share fluctuation line. Fixed 176px plot box;
// tab/range switches and data landings only swap the path, labels
// and readout digits inside it. Sliding a finger across the plot
// inspects that day (touch-pan-y keeps vertical page scroll); the
// readout row above the plot is the parent's, fed by onInspect.
const NationalTeamChart = memo(function NationalTeamChart(props: {
  points: NationalTeamPoint[];
  inspect: number | null;
  onInspect: (index: number | null) => void;
  ariaLabel: string;
}) {
  const { points, inspect, onInspect } = props;
  const first = points[0];
  const last = points[points.length - 1];
  const shownIndex =
    inspect !== null && inspect >= 0 && inspect < points.length
      ? inspect
      : points.length - 1;
  const shown = points[shownIndex];
  if (!first || !last || !shown || points.length < 2) {
    return (
      <div className="flex h-44 items-center justify-center text-sm text-[var(--dim)]">
        历史份额数据不足
      </div>
    );
  }
  let min = Infinity;
  let max = -Infinity;
  for (const point of points) {
    if (point.value < min) min = point.value;
    if (point.value > max) max = point.value;
  }
  const span = max - min || 1;
  const pad = span * 0.06;
  const lo = min - pad;
  const hi = max + pad;
  const color = last.value >= first.value ? "var(--up)" : "var(--down)";
  const W = 720;
  const H = 352;
  const x = (i: number) => (i / (points.length - 1)) * W;
  const y = (v: number) => ((hi - v) / (hi - lo)) * H;
  const line = points
    .map(
      (point, i) =>
        `${i === 0 ? "M" : "L"}${x(i).toFixed(1)},${y(point.value).toFixed(1)}`,
    )
    .join(" ");
  const area = `${line} L${W},${H} L0,${H} Z`;
  const shownLeftPct = (shownIndex / (points.length - 1)) * 100;
  const shownTopPct = ((hi - shown.value) / (hi - lo)) * 100;

  function onPointer(event: PointerEvent<HTMLDivElement>) {
    const rect = event.currentTarget.getBoundingClientRect();
    const ratio = (event.clientX - rect.left) / rect.width;
    const index = Math.round(ratio * (points.length - 1));
    onInspect(Math.max(0, Math.min(points.length - 1, index)));
  }

  return (
    <div>
      <div
        className="relative h-44 touch-pan-y"
        role="img"
        aria-label={props.ariaLabel}
        onPointerDown={onPointer}
        onPointerMove={(event) => {
          if (event.buttons > 0 || event.pointerType === "mouse") {
            onPointer(event);
          }
        }}
        onPointerLeave={() => onInspect(null)}
      >
        <svg
          viewBox={`0 0 ${W} ${H}`}
          preserveAspectRatio="none"
          className="block h-full w-full"
          aria-hidden="true"
        >
          {[0.25, 0.5, 0.75].map((ratio) => (
            <line
              key={ratio}
              x1={0}
              x2={W}
              y1={H * ratio}
              y2={H * ratio}
              stroke="var(--border)"
              strokeWidth={1}
              vectorEffect="non-scaling-stroke"
            />
          ))}
          <path d={area} fill={color} opacity={0.1} />
          <path
            d={line}
            fill="none"
            stroke={color}
            strokeWidth={2}
            vectorEffect="non-scaling-stroke"
          />
          <line
            x1={x(shownIndex)}
            x2={x(shownIndex)}
            y1={0}
            y2={H}
            stroke="var(--dim)"
            strokeWidth={1}
            strokeDasharray="4 4"
            vectorEffect="non-scaling-stroke"
          />
        </svg>
        {/* Current/inspected point marker as HTML so the stretched
            SVG cannot squash it into an ellipse. */}
        <span
          aria-hidden="true"
          className="pointer-events-none absolute h-2.5 w-2.5 -translate-x-1/2 -translate-y-1/2 rounded-full border-2 border-[var(--surface)]"
          style={{
            left: `${shownLeftPct}%`,
            top: `${shownTopPct}%`,
            backgroundColor: color,
          }}
        />
        <span className="num pointer-events-none absolute left-0 top-0 rounded bg-[var(--surface)]/70 px-0.5 text-[11px] leading-4 text-[var(--dim)]">
          {Math.round(max).toLocaleString("en-US")}
        </span>
        <span className="num pointer-events-none absolute bottom-0 left-0 rounded bg-[var(--surface)]/70 px-0.5 text-[11px] leading-4 text-[var(--dim)]">
          {Math.round(min).toLocaleString("en-US")}
        </span>
      </div>
      <div className="num flex h-5 items-center justify-between text-[11px] leading-5 text-[var(--dim)]">
        <span>{first.date}</span>
        <span>
          {points[Math.floor(points.length / 2)]?.date ?? ""}
        </span>
        <span>{last.date}</span>
      </div>
    </div>
  );
});

const NationalTeamSection = memo(function NationalTeamSection() {
  const queryClient = useQueryClient();
  const query = useQuery({
    queryKey: ["national-team-etf"],
    queryFn: () => api.getNationalTeamEtf({ force: false }),
    // Seed from the last seen payload (memory, then storage) so a
    // remount paints the real numbers with their data date instead
    // of the placeholder; stale seed refetches in the background and
    // structural sharing confines the landing to moved digits.
    initialData: () => {
      const cached = readQueryCache<NationalTeamData>(
        "national-team-etf-v3",
        7 * 24 * 60 * 60 * 1000,
      );
      return cached?.data ? cached : undefined;
    },
    initialDataUpdatedAt: 0,
    staleTime: 60 * 60 * 1000,
    refetchOnWindowFocus: false,
    notifyOnChangeProps: ["data", "error"],
    structuralSharing: shareNationalTeamData,
    placeholderData: (previous) => previous,
  });
  useEffect(() => {
    if (query.data?.data) writeQueryCache("national-team-etf-v3", query.data);
  }, [query.data]);
  const [refreshError, setRefreshError] = useState<string | null>(null);
  useEffect(() => {
    if (query.data && query.data.error === null) setRefreshError(null);
  }, [query.data]);
  const refresh = useMutation({
    meta: SKIP_AUTO_INVALIDATE,
    mutationFn: () => api.getNationalTeamEtf({ force: true }),
    onSuccess: (data) => {
      // Write straight into the card's query; structural sharing
      // makes an unchanged landing render nothing. Old numbers stay
      // visible while the button spins — never cleared.
      queryClient.setQueryData(["national-team-etf"], data);
      setRefreshError(data.error);
    },
    onError: (error) =>
      setRefreshError(error instanceof Error ? error.message : String(error)),
  });
  const data =
    query.data?.data ??
    (retainedQueryData.get("national-team-etf-v3") as NationalTeamData | undefined)
      ?.data ??
    null;
  const error =
    refreshError ??
    query.data?.error ??
    (query.error ? query.error.message : null);
  const updating = refresh.isPending;
  const groups = data?.groups ?? NATIONAL_TEAM_PLACEHOLDER;
  // Conclusion reads the money flow when prices were available and
  // falls back to the share change (labeled 亿份） when they were not.
  const total20Value = data?.total20Yi ?? data?.total20ShareChangeYi ?? null;
  const total20Unit = data?.total20Yi != null ? "亿" : "亿份";
  const direction =
    total20Value === null
      ? ""
      : total20Value > 0
        ? "托底申购"
        : total20Value < 0
          ? "净流出"
          : "基本持平";
  const daySixValue = data?.daySixYi ?? data?.daySixShareChangeYi ?? null;
  const daySixUnit = data?.daySixYi != null ? "亿" : "亿份";
  // Tab/range selection is local card state: switching swaps only
  // the chart path, readout and the numbers row inside the card's
  // fixed geometry — scroll, briefing expansion and sibling
  // sections are never touched.
  const [groupName, setGroupName] = useState<string>(loadNationalTeamGroup);
  const [range, setRange] = useState<NationalTeamRange>(
    loadNationalTeamRange,
  );
  const [inspect, setInspect] = useState<number | null>(null);
  const pickGroup = useCallback((name: string) => {
    retainedNationalTeamGroup = name;
    try {
      localStorage.setItem("ge-gu-national-team-group", name);
    } catch {
      // Storage unavailable: module memory still holds the choice.
    }
    setGroupName(name);
    setInspect(null);
  }, []);
  const pickRange = useCallback((next: NationalTeamRange) => {
    retainedNationalTeamRange = next;
    try {
      localStorage.setItem("ge-gu-national-team-range", next);
    } catch {
      // Storage unavailable: module memory still holds the choice.
    }
    setRange(next);
    setInspect(null);
  }, []);
  const selected: NationalTeamGroup =
    groups.find((group) => group.name === groupName) ??
    groups[0] ?? {
      name: groupName,
      etfCount: 0,
      totalSharesYi: 0,
      dayFlowYi: null,
      flow20Yi: null,
      dayShareChangeYi: null,
      flow20ShareChangeYi: null,
      historyShares: null,
    };
  const historyDates = data?.historyDates ?? null;
  const historyShares = selected.historyShares;
  const hasHistory = historyDates !== null && historyShares !== null;
  const rangeOption =
    NATIONAL_TEAM_RANGES.find((option) => option.key === range) ??
    NATIONAL_TEAM_RANGES[0];
  const rangePoints = rangeOption?.points ?? 66;
  const rangeLabel = rangeOption?.label ?? "近3月";
  const chartPoints = useMemo<NationalTeamPoint[]>(() => {
    if (!historyDates || !historyShares) return [];
    const start =
      rangePoints > 0
        ? Math.max(0, historyDates.length - rangePoints)
        : 0;
    const points: NationalTeamPoint[] = [];
    for (let i = start; i < historyDates.length; i += 1) {
      const date = historyDates[i];
      const value = historyShares[i];
      if (date && value !== null && value !== undefined) {
        points.push({ date, value });
      }
    }
    return points;
  }, [historyDates, historyShares, rangePoints]);
  const chartFirst = chartPoints[0];
  const chartLast = chartPoints[chartPoints.length - 1];
  const chartShown =
    (inspect !== null ? chartPoints[inspect] : undefined) ?? chartLast;
  const chartChangePct =
    chartFirst && chartLast && chartFirst.value > 0
      ? ((chartLast.value - chartFirst.value) / chartFirst.value) * 100
      : null;
  return (
    <section className="pt-8" aria-label="国家队资金">
      <div className="flex items-center gap-3">
        <h2 className="shrink-0 text-lg font-semibold">国家队资金</h2>
        {/* Status slot: data date normally, error when the last
            update failed (the date stays in the card footer). Fixed
            header row, so neither appearance moves anything. */}
        <span
          role={error ? "alert" : "status"}
          title={error ?? undefined}
          className="min-w-0 flex-1 truncate text-right text-xs"
          style={{ color: error ? "var(--up)" : "var(--dim)" }}
        >
          {error ??
            (data ? `数据日期 ${fmtTradeDate(data.dataDate)}` : "")}
        </span>
        <button
          type="button"
          aria-label="刷新国家队资金数据"
          disabled={updating}
          onClick={() => refresh.mutate()}
          className="flex w-[4.5rem] shrink-0 items-center justify-center whitespace-nowrap rounded-full border border-[var(--border)] bg-[var(--surface)] px-2 py-1 text-sm disabled:opacity-60"
        >
          {updating ? (
            <span className="flex items-center gap-1.5 whitespace-nowrap">
              <Spinner label="国家队资金更新中" /> 更新中
            </span>
          ) : (
            "刷新"
          )}
        </button>
      </div>
      <div className="mt-3 rounded-2xl border border-[var(--border)] bg-[var(--surface)] p-4">
        {/* Two fixed conclusion lines: 20-day six-group trend first
            (direction is the reliable read), then the latest day
            with its historical percentile. */}
        <p className="h-6 truncate text-[15px] leading-6">
          {data && total20Value !== null ? (
            <>
              近20日六大宽基
              {data.total20Yi != null ? "净申购" : "份额变化"}{" "}
              <span
                className="num font-semibold"
                style={{ color: changeColor(total20Value) }}
              >
                {fmtYiSigned(total20Value)}
                {total20Unit}
              </span>{" "}
              · {direction}
            </>
          ) : data ? (
            <>宽基ETF总份额 · 数据日期 {fmtTradeDate(data.dataDate)}</>
          ) : error ? (
            <span className="text-[var(--up)]">数据加载失败，点刷新重试</span>
          ) : (
            <span className="text-[var(--dim)]">正在加载宽基ETF份额…</span>
          )}
        </p>
        <p className="h-6 truncate text-sm leading-6 text-[var(--dim)]">
          {data && daySixValue !== null ? (
            <>
              最新一日六组{data.daySixYi != null ? "净申购" : "份额变化"}合计{" "}
              <span
                className="num font-medium"
                style={{ color: changeColor(daySixValue) }}
              >
                {fmtYiSigned(daySixValue)}
                {daySixUnit}
              </span>
            </>
          ) : (
            ""
          )}
        </p>
        {/* Six group capsule tabs; switching swaps only the chart
            and numbers below, inside fixed geometry. */}
        <div
          role="group"
          aria-label="切换宽基分组"
          className="mt-3 grid h-9 grid-cols-6 rounded-full border border-[var(--border)] bg-[var(--surface-alt)] p-0.5"
        >
          {NATIONAL_TEAM_GROUP_NAMES.map((name) => {
            const active = name === selected.name;
            return (
              <button
                key={name}
                type="button"
                aria-label={`查看${name}总份额波动图`}
                aria-pressed={active}
                onClick={() => pickGroup(name)}
                className="min-h-0 min-w-0 whitespace-nowrap rounded-full px-0 text-[11px] font-semibold tracking-tight sm:text-xs"
                style={
                  active
                    ? {
                        backgroundColor: "var(--segment-active)",
                        color: "var(--segment-active-text)",
                      }
                    : { color: "var(--dim)" }
                }
              >
                {name}
              </button>
            );
          })}
        </div>
        {data !== null && !hasHistory ? (
          /* Honest degrade: the history series did not arrive, so
              show the latest numbers list and say the chart data is
              missing instead of drawing anything invented. The
              min-height matches the chart block so a later landing
              with history does not move the sections below. */
          <div className="mt-2 min-h-[18.25rem]">
            <div className="grid h-5 grid-cols-[minmax(0,1fr)_4.25rem_4.5rem_4rem] items-center gap-x-1.5 text-[11px] leading-5 text-[var(--dim)]">
              <span>分组</span>
              <span className="text-right">总份额</span>
              <span className="text-right">近20日</span>
              <span className="text-right">单日</span>
            </div>
            {groups.map((group) => (
              <NationalTeamRow
                key={group.name}
                name={group.name}
                etfCount={group.etfCount}
                totalSharesYi={group.totalSharesYi}
                flow20Yi={group.flow20Yi}
                dayFlowYi={group.dayFlowYi}
                emphasis={
                  group.name === "沪深300" || group.name === "上证50"
                }
              />
            ))}
            <p className="flex h-6 items-center text-xs text-[var(--dim)]">
              历史份额序列未取到，波动图暂不可用，点刷新重试。
            </p>
          </div>
        ) : (
          <>
            {/* Readout (inspected day, else latest) + range switch,
                one fixed-height row. */}
            <div className="mt-2 flex h-9 items-center justify-between gap-2">
              <p className="min-w-0 truncate text-sm leading-9">
                {chartShown ? (
                  <>
                    {inspect !== null && (
                      <span className="num text-xs text-[var(--dim)]">
                        {chartShown.date}{" "}
                      </span>
                    )}
                    <span className="num font-semibold">
                      {fmtSharesYi(chartShown.value)}
                    </span>
                    {inspect === null && chartChangePct !== null && (
                      <span
                        className="num pl-1.5 text-xs font-medium"
                        style={{ color: changeColor(chartChangePct) }}
                      >
                        {rangeLabel}{" "}
                        {chartChangePct >= 0 ? "+" : ""}
                        {chartChangePct.toFixed(1)}%
                      </span>
                    )}
                  </>
                ) : (
                  <span className="text-[var(--dim)]">
                    {error
                      ? "份额走势加载失败"
                      : "正在加载份额走势…"}
                  </span>
                )}
              </p>
              <div
                role="group"
                aria-label="切换波动图时间范围"
                className="flex shrink-0 rounded-full border border-[var(--border)] bg-[var(--surface-alt)] p-0.5"
              >
                {NATIONAL_TEAM_RANGES.map((option) => {
                  const active = option.key === range;
                  return (
                    <button
                      key={option.key}
                      type="button"
                      aria-label={`查看${option.label}波动图`}
                      aria-pressed={active}
                      onClick={() => pickRange(option.key)}
                      className="min-h-7 whitespace-nowrap rounded-full px-2 text-xs font-semibold"
                      style={
                        active
                          ? {
                              backgroundColor: "var(--segment-active)",
                              color: "var(--segment-active-text)",
                            }
                          : { color: "var(--dim)" }
                      }
                    >
                      {option.label}
                    </button>
                  );
                })}
              </div>
            </div>
            {hasHistory ? (
              <NationalTeamChart
                points={chartPoints}
                inspect={inspect}
                onInspect={setInspect}
                ariaLabel={`${selected.name}组ETF总份额${rangeLabel}波动图，从 ${chartFirst?.date ?? ""} 的 ${chartFirst ? fmtSharesYi(chartFirst.value) : ""} 亿份到 ${chartLast?.date ?? ""} 的 ${chartLast ? fmtSharesYi(chartLast.value) : ""} 亿份。在图上滑动可查看每日总份额。`}
              />
            ) : (
              <div>
                <div className="flex h-44 items-center justify-center text-sm text-[var(--dim)]">
                  {error ? "数据加载失败，点刷新重试" : "正在加载…"}
                </div>
                <div className="h-5" />
              </div>
            )}
            {/* Selected group's numbers under the chart. */}
            <div className="mt-2 grid h-[3.25rem] grid-cols-3 gap-x-3 border-t border-[var(--border)] pt-2">
              <div className="min-w-0">
                <p className="truncate text-[11px] leading-4 text-[var(--dim)]">
                  总份额（亿份）
                  {selected.etfCount > 0 && `·${selected.etfCount}只`}
                </p>
                <p className="num truncate text-[15px] font-semibold leading-6">
                  {data ? fmtSharesYi(selected.totalSharesYi) : "--"}
                </p>
              </div>
              <div className="min-w-0">
                <p className="truncate text-[11px] leading-4 text-[var(--dim)]">
                  {selected.flow20Yi !== null
                    ? "近20日净申购"
                    : "近20日份额变化"}
                </p>
                <p
                  className="num truncate text-[15px] font-semibold leading-6"
                  style={{
                    color: changeColor(
                      data
                        ? (selected.flow20Yi ?? selected.flow20ShareChangeYi)
                        : null,
                    ),
                  }}
                >
                  {data &&
                  (selected.flow20Yi ?? selected.flow20ShareChangeYi) !==
                    null
                    ? `${fmtYiSigned(
                        selected.flow20Yi ?? selected.flow20ShareChangeYi ?? 0,
                      )}${selected.flow20Yi !== null ? "亿" : "亿份"}`
                    : "--"}
                </p>
              </div>
              <div className="min-w-0">
                <p className="truncate text-[11px] leading-4 text-[var(--dim)]">
                  {selected.dayFlowYi !== null
                    ? "单日净申购"
                    : "单日份额变化"}
                </p>
                <p
                  className="num truncate text-[15px] font-semibold leading-6"
                  style={{
                    color: changeColor(
                      data
                        ? (selected.dayFlowYi ?? selected.dayShareChangeYi)
                        : null,
                    ),
                  }}
                >
                  {data &&
                  (selected.dayFlowYi ?? selected.dayShareChangeYi) !== null
                    ? `${fmtYiSigned(
                        selected.dayFlowYi ?? selected.dayShareChangeYi ?? 0,
                      )}${selected.dayFlowYi !== null ? "亿" : "亿份"}`
                    : "--"}
                </p>
              </div>
            </div>
          </>
        )}
        {/* 口径说明 + 来源/日期/单位： reserved height so the note
            never grows the card when data lands. */}
        <p className="mt-3 min-h-[3.75rem] text-xs leading-5 text-[var(--dim)]">
          份额为ETF总份额（全体持有人合计），资金为逐只份额变化×收盘价估算，不等同于国家队买卖；沪深300/上证50组国家队占比高，参考意义最大。
        </p>
        <p className="h-5 truncate text-xs leading-5 text-[var(--dim)]">
          来源 沪深交易所每日份额
          {data ? ` · 数据日期 ${fmtTradeDate(data.dataDate)}` : ""}
        </p>
      </div>
    </section>
  );
});

const SectorBoardsSection = memo(function SectorBoardsSection() {
  const queryClient = useQueryClient();
  const [market, setMarket] = useState<SectorMarket>(loadSectorMarket);
  const pickMarket = (next: SectorMarket) => {
    setMarket(next);
    try {
      localStorage.setItem(SECTOR_MARKET_KEY, next);
    } catch {
      // Storage unavailable (private mode): the switch still works
      // for this visit, it just is not remembered.
    }
  };
  const [pendingJob, setPendingJob] = useState<number | null>(null);
  const [jobError, setJobError] = useState<string | null>(null);
  const handledJobs = useRef(new Set<number>());
  const boards = useQuery({
    queryKey: ["sector-boards"],
    queryFn: () => api.getSectorBoards({ force: false }),
    // Seed from this device's last board (pass 12) so a remount
    // paints the tiles immediately instead of the skeleton; the
    // stale seed refetches in the background and structural sharing
    // confines any landing to moved tiles. Status is normalized to
    // done: a persisted pending job belongs to the previous mount.
    initialData: () => {
      const cached = readQueryCache<SectorBoardsData>(
        "sector-boards",
        24 * 60 * 60 * 1000,
      );
      return cached?.board
        ? {
            status: "done" as const,
            jobId: null,
            board: cached.board,
            error: null,
          }
        : undefined;
    },
    initialDataUpdatedAt: 0,
    staleTime: 60 * 1000,
    refetchOnWindowFocus: false,
    // Re-render only when the board data itself changes. Without this,
    // every refetch (the 5-minute intraday recheck, the server
    // broadcast + local job-done invalidation pair) flipped
    // fetchStatus idle→fetching→idle and re-rendered the whole
    // section — all 18 emoji tiles — twice per cycle even when the
    // returned board was byte-identical, which the phone webview
    // repainted as a page flash （热门板块刷新导致页面刷新）. With
    // structural sharing an identical refetch keeps the data identity,
    // so it now renders nothing at all.
    notifyOnChangeProps: ["data", "error", "isLoading"],
    // Pass 6: a landing whose tile numbers did not move keeps the
    // previous board identity (fresh fetchedAt stamps alone used to
    // re-render the whole section — the remaining 热门板块刷新 flash
    // after the holdings list was fixed).
    structuralSharing: shareSectorData,
    placeholderData: (previous) => previous,
    // While either market is intraday, re-check every 5 minutes so an
    // open page keeps showing today's moves (the server only starts a
    // fetch job when its 5-minute intraday cache has expired).
    refetchInterval: (query) => {
      const board = query.state.data?.board;
      return board &&
        (board.aShare.mode === "intraday" || board.us.mode === "intraday")
        ? 5 * 60 * 1000
        : false;
    },
  });
  useEffect(() => {
    const data = boards.data;
    if (!data) return;
    if (data.board) writeQueryCache("sector-boards", data);
    if (data.status === "pending" && data.jobId) {
      setPendingJob(data.jobId);
    } else if (data.status === "failed") {
      setJobError(data.error ?? "板块数据取数任务启动失败，请稍后再试。");
    }
  }, [boards.data]);
  const job = useQuery({
    queryKey: ["job", pendingJob ?? 0],
    queryFn: () => api.getJob({ jobId: pendingJob as number }),
    enabled: pendingJob !== null,
    refetchInterval: 3000,
    refetchOnWindowFocus: false,
    // Same isolation as the boards query: the 3-second job poll must
    // not re-render the section on every fetchStatus flip while a
    // refresh runs (~a minute of whole-grid repaints). Only the
    // job's data (pending → done/failed) matters here.
    notifyOnChangeProps: ["data"],
  });
  useEffect(() => {
    const data = job.data;
    if (!data || data.status === "pending" || handledJobs.current.has(data.jobId)) {
      return;
    }
    handledJobs.current.add(data.jobId);
    setPendingJob(null);
    if (data.status === "failed") {
      // No refetch here: the cache is still stale, so refetching would
      // immediately start another job and loop on a broken source.
      setJobError(data.error ?? "板块数据更新失败，请稍后再试。");
    } else {
      setJobError(null);
      // No local invalidation: saveSectorBoards already broadcasts
      // ["sector-boards"] when the new board lands. Invalidating here
      // too refetched and re-rendered the section a second time —
      // the double-invalidation pass 5 removed from the price job
      // （热门板块刷新还是有问题， pass 6).
    }
  }, [job.data, queryClient]);
  const refresh = useMutation({
    meta: SKIP_AUTO_INVALIDATE,
    mutationFn: () => api.getSectorBoards({ force: true }),
    onSuccess: (data) => {
      if (data.status === "pending" && data.jobId) {
        setJobError(null);
        setPendingJob(data.jobId);
      } else if (data.status === "failed") {
        setJobError(data.error ?? "板块数据更新失败，请稍后再试。");
      } else {
        // Settled close served from cache (no job started): write the
        // response straight into the query instead of invalidating
        // and refetching. Structural sharing keeps the previous
        // board identity, so the tap renders nothing at all.
        queryClient.setQueryData(["sector-boards"], data);
      }
    },
    onError: (error) =>
      setJobError(error instanceof Error ? error.message : String(error)),
  });
  // Pass 14: retained board fallback, same never-disappear rule as
  // holdings/briefing — an evicted/recreated sector query keeps
  // showing the last board instead of the skeleton.
  const board =
    boards.data?.board ??
    (retainedQueryData.get("sector-boards") as SectorBoardsData | undefined)
      ?.board ??
    null;
  const updating = pendingJob !== null || refresh.isPending;
  // Group label from the server's mode: intraday is always today's
  // session; a close dated today (Asia/Shanghai) is 今日收盘， an older
  // A股 close is 上一交易日， and a US close is 隔夜 from China.
  const todayCst = new Intl.DateTimeFormat("en-CA", {
    timeZone: "Asia/Shanghai",
  }).format(new Date());
  // A股 lunch break (11:30-13:00) still shows today's morning moves,
  // but the badge says 午休 instead of 盘中 until the afternoon session.
  const cstParts = new Intl.DateTimeFormat("en-US", {
    timeZone: "Asia/Shanghai",
    hour: "2-digit",
    minute: "2-digit",
    hourCycle: "h23",
  }).formatToParts(new Date());
  const cstMinutes =
    Number(cstParts.find((p) => p.type === "hour")?.value ?? 0) * 60 +
    Number(cstParts.find((p) => p.type === "minute")?.value ?? 0);
  const aLunch =
    board?.aShare.mode === "intraday" && cstMinutes >= 690 && cstMinutes < 780;
  const aLabel = !board
    ? "上一交易日"
    : board.aShare.mode === "intraday"
      ? aLunch
        ? "午间休市·今日"
        : "盘中·今日"
      : board.aShare.tradeDate === todayCst
        ? "今日收盘"
        : "上一交易日";
  const usLabel =
    board && board.us.mode === "intraday" ? "盘中·今日（美东）" : "隔夜";
  // Prominent status badge beside the module title: which session the
  // visible group's numbers belong to, with the trade date, following
  // the 大A/美股 switch. 盘中 gets a pulsing green dot; 午间休市 amber,
  // 今日收盘 blue, 上一交易日 grey.
  const statusGroup = board ? (market === "a" ? board.aShare : board.us) : null;
  // 今日收盘 is A股-only (close dated today in China); a US close is
  // always the previous session from China, so it reads 上一交易日.
  const statusKind: "intraday" | "lunch" | "closed-today" | "prev-day" | null =
    !statusGroup
      ? null
      : statusGroup.mode === "intraday"
        ? market === "a" && aLunch
          ? "lunch"
          : "intraday"
        : market === "a" && statusGroup.tradeDate === todayCst
          ? "closed-today"
          : "prev-day";
  const statusText =
    statusKind === null || !statusGroup
      ? null
      : `${
          statusKind === "intraday"
            ? "盘中"
            : statusKind === "lunch"
              ? "午间休市"
              : statusKind === "closed-today"
                ? "今日收盘"
                : "上一交易日"
        }${statusGroup.tradeDate ? ` · ${fmtTradeDate(statusGroup.tradeDate)}` : ""}`;
  // Phone-width short form so title + badge + 大A/美股 capsule + 刷新
  // fit on one non-wrapping row; the full text stays in the aria-label
  // and returns at sm widths.
  const statusShortText =
    statusKind === null || !statusGroup
      ? null
      : `${
          statusKind === "intraday"
            ? "盘中"
            : statusKind === "lunch"
              ? "午休"
              : statusKind === "closed-today"
                ? "今日收盘"
                : "上交易日"
        }${statusGroup.tradeDate ? `·${fmtTradeDateShort(statusGroup.tradeDate)}` : ""}`;
  // Stable object identity per status kind, so a section re-render
  // never rewrites the badge's style attribute.
  const statusStyle = useMemo<CSSProperties>(
    () =>
      statusKind === "intraday"
        ? {
            color: "var(--tier-low)",
            backgroundColor: "var(--tier-low-bg)",
            border: "1px solid var(--tier-low)",
          }
        : statusKind === "lunch"
          ? {
              color: "var(--tier-high)",
              backgroundColor: "var(--tier-high-bg)",
              border: "1px solid var(--tier-high)",
            }
          : statusKind === "closed-today"
            ? {
                color: "var(--tier-fair)",
                backgroundColor: "var(--tier-fair-bg)",
                border: "1px solid var(--tier-fair)",
              }
            : {
                color: "var(--dim)",
                backgroundColor: "var(--surface-alt)",
                border: "1px solid var(--border)",
              },
    [statusKind],
  );
  // The reserved status line carries errors only (job failure, or the
  // visible group's own fetch error folded in here instead of an
  // extra paragraph inside the group that grew the section height).
  // While a refresh runs it stays empty: the only moving part is the
  // small spinner inside the 刷新 button, tiles keep showing.
  const visibleGroupError = board
    ? (market === "a" ? board.aShare.error : board.us.error)
    : null;
  const statusError = updating ? null : (jobError ?? visibleGroupError);
  return (
    <section className="pt-8" aria-label="热门板块涨跌">
      {/* One non-wrapping row: title + status badge + 大A/美股 capsule +
          刷新， with smaller type on phones so all four fit. */}
      <div className="flex flex-nowrap items-center gap-1.5 sm:gap-2">
        <h2 className="shrink-0 whitespace-nowrap text-[15px] font-semibold sm:text-lg">
          热门板块涨跌
        </h2>
        {statusText && (
          <span
            role="status"
            aria-label={`当前板块数据状态：${statusText}`}
            className="flex shrink-0 items-center gap-1 whitespace-nowrap rounded-full px-1.5 py-0.5 text-[11px] font-semibold leading-4 sm:gap-1.5 sm:px-2.5 sm:py-1 sm:text-[13px] sm:leading-5"
            style={statusStyle}
          >
            {statusKind === "intraday" && (
              <span
                aria-hidden="true"
                className="h-1.5 w-1.5 shrink-0 rounded-full bg-current sm:h-2 sm:w-2"
              />
            )}
            <span className="sm:hidden">{statusShortText}</span>
            <span className="hidden sm:inline">{statusText}</span>
          </span>
        )}
        <div className="ml-auto flex shrink-0 items-center gap-1.5 sm:gap-2">
          <div
            role="group"
            aria-label="切换板块市场"
            className="flex rounded-full border border-[var(--border)] bg-[var(--surface-alt)] p-0.5"
          >
            {(
              [
                { key: "a", label: "大A" },
                { key: "us", label: "美股" },
              ] as const
            ).map((option) => {
              const active = market === option.key;
              return (
                <button
                  key={option.key}
                  type="button"
                  aria-label={`查看${option.key === "a" ? "A股" : "美股"}热门板块`}
                  aria-pressed={active}
                  onClick={() => pickMarket(option.key)}
                  className="min-h-7 whitespace-nowrap rounded-full px-2 text-xs font-semibold sm:min-h-8 sm:px-3.5 sm:text-sm"
                  style={
                    active
                      ? {
                          backgroundColor: "var(--segment-active)",
                          color: "var(--segment-active-text)",
                        }
                      : { color: "var(--dim)" }
                  }
                >
                  {option.label}
                </button>
              );
            })}
          </div>
          <button
            type="button"
            aria-label="刷新板块涨跌数据"
            disabled={updating}
            onClick={() => refresh.mutate()}
            className="flex min-h-7 w-10 items-center justify-center whitespace-nowrap rounded-full border border-[var(--border)] bg-[var(--surface)] px-1 py-0.5 text-xs disabled:opacity-60 sm:min-h-8 sm:w-[4.5rem] sm:px-2 sm:py-1 sm:text-sm"
          >
            {updating ? (
              <span className="flex items-center gap-1">
                <Spinner label="板块数据更新中" />
                {/* Phone row stays one line: spinner only, the 更新中
                    notice also shows under the header. */}
                <span className="hidden sm:inline">更新中</span>
              </span>
            ) : (
              "刷新"
            )}
          </button>
        </div>
      </div>
      {!board && (boards.isLoading || updating) && (
        <div role="status" aria-label="正在加载板块涨跌">
          {/* Skeleton shaped exactly like the loaded board (status
              line, group title, leader line, 18 tiles, source line,
              footer reserve) so the board landing — first open, or
              the first fetch job finishing — does not grow the
              section and shove the page footer / scroll position.
              Shown for the whole first fetch, not just the initial
              query: the job-pending minutes used to render a short
              text block that the full grid then replaced. */}
          <p className="mt-1 flex h-4 items-center gap-2 overflow-hidden text-[13px] leading-4 text-[var(--dim)]">
            <Spinner label="加载中" />
            <span className="truncate">正在加载 A股热门板块与美股板块涨跌…</span>
          </p>
          <div className="pt-2">
            <div className="flex h-6 items-center justify-between gap-3">
              <h3 className="text-base font-semibold">
                {market === "a" ? "A股热门板块" : "美股板块"}
              </h3>
            </div>
            <p className="mt-1 h-5 text-sm leading-5" />
            <div className="mt-3 grid grid-cols-2 gap-2 sm:grid-cols-3">
              {Array.from({ length: 18 }, (_, i) => (
                <div
                  key={i}
                  className="h-[58px] rounded-xl border border-[var(--border)] bg-[var(--surface)]"
                />
              ))}
            </div>
            <p className="mt-2 h-4 text-xs leading-4" />
          </div>
          <p className="min-h-[3.75rem] pt-3 text-xs leading-4 sm:min-h-11" />
        </div>
      )}
      {boards.error && !board && (
        <div className="pt-3">
          <p role="alert" className="text-sm text-[var(--up)]">
            板块涨跌加载失败：{boards.error.message}
          </p>
          <button
            type="button"
            aria-label="重试加载板块涨跌"
            onClick={() => boards.refetch()}
            className="mt-2 rounded-full border border-[var(--border)] bg-[var(--surface)] px-4 py-1 text-sm"
          >
            重试
          </button>
        </div>
      )}
      {board && (
        <>
          {/* Reserved status line, errors only: height is fixed, and
              a refresh in flight puts nothing here — the tiles keep
              showing and only the 刷新 button's spinner moves. */}
          <p
            role={statusError ? "alert" : "status"}
            title={statusError ?? undefined}
            className="mt-1 flex h-4 items-center gap-2 overflow-hidden text-[13px] leading-4"
            style={{ color: statusError ? "var(--up)" : "var(--dim)" }}
          >
            <span className="truncate">
              {statusError
                ? jobError
                  ? `更新失败：${jobError}下方是上次的数据。`
                  : statusError
                : ""}
            </span>
          </p>
          {/* Both groups stay mounted; switching 大A/美股 only toggles
              visibility. Unmounting one grid and mounting the other
              replaced all 18 tile DOM nodes on every switch — a
              full-grid repaint that read as a page refresh. */}
          <SectorGroup
            title="A股热门板块"
            dateLabel={aLabel}
            group={board.aShare}
            updatedAt={board.aShare.fetchedAt ?? board.fetchedAt}
            hidden={market !== "a"}
          />
          <SectorGroup
            title="美股板块"
            dateLabel={usLabel}
            group={board.us}
            updatedAt={board.us.fetchedAt ?? board.fetchedAt}
            hidden={market !== "us"}
          />
          {/* Footer height reserved for the longer 美股 note (3 lines
              on a phone, 2 at sm) so switching markets or a refresh
              landing never grows/shrinks the section. */}
          <p className="min-h-[3.75rem] pt-3 text-xs leading-4 text-[var(--dim)] sm:min-h-11">
            更新于{" "}
            {fmtDateTime(
              (market === "a" ? board.aShare.fetchedAt : board.us.fetchedAt) ??
                board.fetchedAt,
            )}
            。
            {market === "us" &&
              `美股无同花顺板块接口，用主题/板块 ETF 代理（每格标注代码），涨跌为 ETF ${board.us.mode === "intraday" ? "盘中" : "隔夜收盘"}涨跌。`}
          </p>
        </>
      )}
      {/* Terminal no-board state only (first fetch failed / never
          ran). While that fetch is in flight the skeleton above
          holds the section's full height instead. */}
      {!board && !boards.isLoading && !boards.error && !updating && (
        <div className="pt-3">
          <p className="text-sm leading-relaxed text-[var(--dim)]">
            {jobError
              ? `板块数据获取失败：${jobError}`
              : "还没有板块数据，点下方按钮取一次 A股热门板块与美股板块涨跌。"}
          </p>
          <button
            type="button"
            aria-label="获取板块涨跌数据"
            onClick={() => refresh.mutate()}
            className="mt-2 rounded-full border border-[var(--border)] bg-[var(--surface)] px-4 py-1 text-sm"
          >
            获取板块数据
          </button>
        </div>
      )}
    </section>
  );
});

const SectorGroup = memo(function SectorGroup(props: {
  title: string;
  dateLabel: string;
  group: SectorGroupData;
  updatedAt: string;
  hidden: boolean;
}) {
  const { group } = props;
  const intraday = group.mode === "intraday";
  const valid = group.items.filter(
    (item): item is typeof item & { changePct: number } =>
      item.changePct !== null,
  );
  const leader =
    valid.length > 0
      ? valid.reduce((a, b) => (b.changePct > a.changePct ? b : a))
      : null;
  const laggard =
    valid.length > 0
      ? valid.reduce((a, b) => (b.changePct < a.changePct ? b : a))
      : null;
  return (
    <div
      className={props.hidden ? "hidden" : "pt-2"}
      aria-hidden={props.hidden || undefined}
    >
      <div className="flex h-6 items-center justify-between gap-3">
        <h3 className="text-base font-semibold">{props.title}</h3>
        <span className="num whitespace-nowrap text-sm text-[var(--dim)]">
          {intraday ? `更新于 ${fmtTime(props.updatedAt)}` : ""}
        </span>
      </div>
      {leader && laggard && leader.code !== laggard.code ? (
        <p className="mt-1 h-5 overflow-hidden text-sm leading-5 text-[var(--dim)]">
          领涨 {leader.name}{" "}
          <span
            className="num font-medium"
            style={{ color: changeColor(leader.changePct) }}
          >
            {fmtPct(leader.changePct)}
          </span>
          {" · "}领跌 {laggard.name}{" "}
          <span
            className="num font-medium"
            style={{ color: changeColor(laggard.changePct) }}
          >
            {fmtPct(laggard.changePct)}
          </span>
        </p>
      ) : (
        <p className="mt-1 h-5 text-sm leading-5" />
      )}
      {/* The grid always renders (tiles show -- when a value is
          missing) and group errors live in the section's reserved
          status line, so a refresh landing can never collapse or
          grow this block. */}
      <ul className="mt-3 grid grid-cols-2 gap-2 sm:grid-cols-3">
        {group.items.map((item) => (
          <SectorTile
            key={item.code}
            name={item.name}
            icon={item.icon}
            code={item.code}
            indexName={item.indexName}
            changePct={item.changePct}
          />
        ))}
      </ul>
      <p className="mt-2 h-4 overflow-hidden text-xs leading-4 text-[var(--dim)]">
        数据由{group.source}提供 · {props.dateLabel}
        {intraday ? "涨跌（对上一交易日收盘）" : "收盘涨跌"}
        {group.tradeDate ? `（${fmtTradeDate(group.tradeDate)}）` : ""}
      </p>
    </div>
  );
});

// One sector tile, memoised on primitive props: a board refresh
// replaces every item object, but a tile whose changePct did not move
// skips rendering entirely, so only the digits that actually changed
// repaint — the same isolation the realtime price cells use. Before
// this the tiles were plain <li> elements and every refresh
// re-rendered all 18 (emoji included) at once.
const SectorTile = memo(function SectorTile(props: {
  name: string;
  icon: string;
  code: string;
  indexName: string;
  changePct: number | null;
}) {
  const { changePct } = props;
  return (
    <li
      title={`${props.indexName} ${props.code}`}
      className="h-[58px] rounded-xl border border-[var(--border)] bg-[var(--surface-alt)] px-2 py-2.5 sm:px-3"
    >
      <span className="flex items-center justify-between gap-2">
        <span className="flex min-w-0 items-center gap-1">
          <span aria-hidden="true" className="shrink-0">
            {props.icon}
          </span>
          <span className="truncate text-[13px] font-medium leading-5 sm:text-[15px]">
            {props.name}
          </span>
        </span>
        <span
          className="num w-[4.5rem] shrink-0 whitespace-nowrap text-right text-[13px] font-semibold leading-5 sm:w-[5.5rem] sm:text-[15px]"
          style={{ color: changeColor(changePct) }}
          aria-label={
            changePct === null
              ? `${props.name}暂无数据`
              : `${props.name}${changePct > 0 ? "涨" : changePct < 0 ? "跌" : "平"}${fmtPct(changePct)}`
          }
        >
          {changePct === null
            ? "--"
            : `${changePct > 0 ? "▲" : changePct < 0 ? "▼" : "—"} ${fmtPct(changePct)}`}
        </span>
      </span>
      <span className="block truncate pt-0.5 text-[11px] leading-4 text-[var(--dim)]">
        {props.indexName} · {props.code}
      </span>
    </li>
  );
});

// "2026-12-14" -> "12月14日" (trade dates are plain calendar dates, no
// timezone conversion).
function fmtTradeDate(isoDate: string): string {
  const parts = isoDate.split("-").map(Number);
  const month = parts[1];
  const day = parts[2];
  if (!month || !day) return isoDate;
  return `${month}月${day}日`;
}

// Compact m/d form for the phone-width status badge in the one-row
// sector-board header.
function fmtTradeDateShort(isoDate: string): string {
  const parts = isoDate.split("-").map(Number);
  const month = parts[1];
  const day = parts[2];
  if (!month || !day) return isoDate;
  return `${month}/${day}`;
}

const StockList = memo(function StockList(props: {
  title: string;
  emptyText: string;
  stocks: HomeStock[];
  showPrice: boolean;
  onOpen: (ref: StockRef) => void;
  onPickGroup: (ref: StockRef) => void;
  onClear?: () => void;
  clearing?: boolean;
}) {
  rememberListPrices(props.stocks);
  return (
    <section className="pt-8">
      <div className="flex items-baseline justify-between gap-3">
        <h2 className="text-lg font-semibold">{props.title}</h2>
        {props.onClear && (
          <button
            type="button"
            aria-label="清空最近查询"
            disabled={props.clearing}
            onClick={props.onClear}
            className="text-sm text-[var(--dim)] underline underline-offset-4 disabled:opacity-60"
          >
            清空
          </button>
        )}
      </div>
      {props.stocks.length === 0 ? (
        <p className="pt-3 text-sm leading-relaxed text-[var(--dim)]">
          {props.emptyText}
        </p>
      ) : (
        <ul className="mt-3 divide-y divide-[var(--border)] rounded-2xl border border-[var(--border)] bg-[var(--surface)]">
          {props.stocks.map((stock) => (
            <RecentRow
              key={stock.thscode}
              thscode={stock.thscode}
              ticker={stock.ticker}
              name={stock.name}
              exchange={stock.exchange}
              assetType={stock.assetType}
              tier={stock.valuationTier}
              tierSource={stock.valuationTierSource}
              inWatchlist={stock.groupIds.length > 0}
              showPrice={props.showPrice}
              onOpen={props.onOpen}
              onPickGroup={props.onPickGroup}
            />
          ))}
        </ul>
      )}
      {props.showPrice && props.stocks.length > 0 && (
        <p className="mt-2 h-4 overflow-hidden text-xs leading-4 text-[var(--dim)]">
          <PriceSourceText fallback="价格：同花顺" />
          。
        </p>
      )}
    </section>
  );
});

// Detail page tabs: the data outgrew one scrolling page, so it is grouped
// like the home tabs — 概览 / 分析 / 板块同行 / 公司. The chosen tab is
// remembered per stock for the session; switching never leaves the page
// or resets the open stock.
type DetailTab = "overview" | "analysis" | "sector" | "company";
const DETAIL_TABS: { key: DetailTab; label: string }[] = [
  { key: "overview", label: "概览" },
  { key: "analysis", label: "分析" },
  { key: "sector", label: "板块同行" },
  { key: "company", label: "公司" },
];

function loadDetailTab(thscode: string): DetailTab {
  try {
    const saved = sessionStorage.getItem(`ge-gu-detail-tab:${thscode}`);
    if (
      saved === "overview" ||
      saved === "analysis" ||
      saved === "sector" ||
      saved === "company"
    ) {
      return saved;
    }
  } catch {
    // Storage unavailable: default to overview.
  }
  return "overview";
}

// Detail header price row. Subscribes to this stock's realtime entry
// itself, so the 4s poll updates only this row — never the whole
// detail page. Header price follows 新浪实时行情 when available; the
// overview snapshot card below stays on 同花顺.
function DetailHeaderPrice(props: {
  thscode: string;
  snapPrice: number | null;
  snapChange: number | null;
  snapChangePct: number | null;
  children?: ReactNode;
}) {
  const { quote } = useRealtimeEntry(props.thscode);
  const sourceLabel = useRealtimeSourceLabel();
  const price = quote?.price ?? props.snapPrice;
  const change = quote ? quote.price - quote.prevClose : props.snapChange;
  const changePct = quote?.changePct ?? props.snapChangePct;
  // Fixed two-row block, always rendered (even before the first quote
  // lands): price row + source row. The source label appearing when
  // Sina first answers, the tier/risk badges arriving with the
  // analysis, and price digits changing width must none of them move
  // the content below. No flash tint — digits only.
  return (
    <div className="pt-3">
      <div className="flex h-9 items-center gap-3">
        <span
          className="num min-w-[13rem] whitespace-nowrap text-3xl font-bold leading-none"
          style={{ color: changeColor(changePct) }}
        >
          {price !== null ? fmtPrice(price) : "--"}
          {price !== null && (
            <span className="pl-2 text-base font-medium">
              {fmtSigned(change)} {fmtPct(changePct)}
            </span>
          )}
        </span>
        {props.children}
      </div>
      <p className="num mt-1.5 h-4 overflow-hidden whitespace-nowrap text-xs leading-4 text-[var(--dim)]">
        {quote && sourceLabel ? sourceLabel : "价格：同花顺"}
      </p>
    </div>
  );
}

const DetailView = memo(function DetailView(props: {
  refStock: StockRef;
  detail: Detail | undefined;
  isLoading: boolean;
  error: Error | null;
  notice?: string;
  groups: { id: number; name: string }[];
  memberIds: Set<number>;
  pickerError: string;
  creatingGroup: boolean;
  pendingToggles: Set<string>;
  holdingPending: boolean;
  onToggleGroup: (groupId: number) => void;
  onCreateGroupAndAdd: (name: string) => void;
  isHolding: boolean;
  onToggleHolding: () => void;
  analysis: Analysis | null;
  analysisLoading: boolean;
  analysisError: string | null;
  onRefreshAnalysis: () => void;
  onRefresh: () => void;
}) {
  const { refStock, detail } = props;
  const [pickerOpen, setPickerOpen] = useState(false);
  const [detailTab, setDetailTab] = useState<DetailTab>(() =>
    loadDetailTab(refStock.thscode),
  );
  useEffect(() => {
    setDetailTab(loadDetailTab(refStock.thscode));
    setPickerOpen(false);
  }, [refStock.thscode]);
  const switchDetailTab = useCallback(
    (tab: DetailTab) => {
      setDetailTab(tab);
      try {
        sessionStorage.setItem(`ge-gu-detail-tab:${refStock.thscode}`, tab);
      } catch {
        // In-memory state still switches the tab.
      }
    },
    [refStock.thscode],
  );
  const selectDetailTab = useCallback(
    (key: string | number) => switchDetailTab(key as DetailTab),
    [switchDetailTab],
  );
  const openAnalysisTab = useCallback(
    () => switchDetailTab("analysis"),
    [switchDetailTab],
  );
  const closeDetailPicker = useCallback(() => setPickerOpen(false), []);
  const snap = detail?.snapshot.item ?? null;
  const headerJudgment =
    detail && refStock.assetType !== "fund-etf"
      ? props.analysis
        ? judgmentFromAnalysis(props.analysis)
        : preliminaryJudgment(detail)
      : null;
  return (
    <section className="pt-5">
      <div className="flex items-start justify-between gap-3">
        <div className="min-w-0">
          <h1 className="truncate text-2xl font-semibold">{refStock.name}</h1>
          <p className="num pt-1 text-sm text-[var(--dim)]">
            {refStock.thscode} · {exchangeName(refStock.exchange)}
            {refStock.assetType === "fund-etf" ? " · ETF" : ""}
            {props.isHolding ? " · 持仓" : ""}
            {props.memberIds.size > 0
              ? ` · 自选：${props.groups
                  .filter((g) => props.memberIds.has(g.id))
                  .map((g) => g.name)
                  .join("、")}`
              : ""}
          </p>
        </div>
        <div className="flex shrink-0 items-center gap-1">
          <button
            type="button"
            aria-label={`${props.isHolding ? "移出持仓" : "加入持仓"} ${refStock.name}`}
            onClick={props.onToggleHolding}
            className="flex w-[4.5rem] items-center justify-center whitespace-nowrap rounded-full border border-[var(--border)] bg-[var(--surface)] px-2 py-2 text-sm"
            style={{ color: props.isHolding ? "var(--accent)" : undefined }}
          >
            {props.holdingPending ? (
              <Spinner label="保存中" />
            ) : props.isHolding ? (
              "已持仓"
            ) : (
              "＋持仓"
            )}
          </button>
          <button
            type="button"
            aria-label={`选择自选组 ${refStock.name}`}
            aria-expanded={pickerOpen}
            onClick={() => setPickerOpen(!pickerOpen)}
            className="flex w-[4.5rem] items-center justify-center whitespace-nowrap rounded-full border border-[var(--border)] bg-[var(--surface)] px-2 py-2 text-sm"
            style={{
              color: props.memberIds.size > 0 ? "var(--gold)" : undefined,
            }}
          >
            {props.memberIds.size > 0 ? "已自选" : "＋自选"}
          </button>
          <button
            type="button"
            aria-label="刷新数据"
            disabled={props.isLoading}
            onClick={props.onRefresh}
            className="flex w-[5.5rem] items-center justify-center whitespace-nowrap rounded-full border border-[var(--border)] bg-[var(--surface)] px-2 py-2 text-sm disabled:opacity-60"
          >
            {props.isLoading ? (
              <span className="flex items-center gap-1.5 whitespace-nowrap">
                <Spinner label="取数中" /> 取数中…
              </span>
            ) : (
              "刷新"
            )}
          </button>
        </div>
      </div>

      <DetailHeaderPrice
        thscode={refStock.thscode}
        snapPrice={snap?.lastPrice ?? null}
        snapChange={snap?.priceChange ?? null}
        snapChangePct={snap?.priceChangeRatioPct ?? null}
      >
        {headerJudgment && <TierBadge tier={headerJudgment.tier} />}
        {props.analysis?.hasRisk && props.analysis.risks.length > 0 && (
          <button
            type="button"
            aria-label="查看风险分析"
            onClick={openAnalysisTab}
            className="rounded-full px-2.5 py-1 text-xs font-bold"
            style={{ color: "var(--risk)", backgroundColor: "var(--risk-bg)" }}
          >
            有风险点
          </button>
        )}
      </DetailHeaderPrice>

      {pickerOpen && (
        <GroupPicker
          stock={refStock}
          groups={props.groups}
          memberIds={props.memberIds}
          error={props.pickerError}
          creating={props.creatingGroup}
          pendingToggles={props.pendingToggles}
          onToggle={props.onToggleGroup}
          onCreateAndAdd={props.onCreateGroupAndAdd}
          onClose={closeDetailPicker}
        />
      )}

      {/* Reserved notice line: refresh starting/finishing must not
          push the detail content down/up. */}
      <p
        role="status"
        className="mt-3 flex h-5 items-center gap-2 overflow-hidden text-sm leading-5"
        style={{
          color:
            props.error && detail ? "var(--up)" : "var(--dim)",
        }}
      >
        {props.isLoading && props.notice && <Spinner label="取数中" />}
        <span className="truncate">{props.notice ?? ""}</span>
      </p>
      {props.isLoading && !detail && (
        <div className="pt-8" role="status" aria-label="正在向同花顺取数">
          <p className="flex items-center justify-center gap-2 text-center text-base text-[var(--dim)]">
            <Spinner label="取数中" />
            正在向同花顺取数：行情、走势、估值、财报，通常需要一两分钟…
          </p>
          <div className="mt-6 space-y-4">
            <div className="h-56 rounded-2xl border border-[var(--border)] bg-[var(--surface)]" />
            <div className="h-32 rounded-2xl border border-[var(--border)] bg-[var(--surface)]" />
            <div className="h-64 rounded-2xl border border-[var(--border)] bg-[var(--surface)]" />
          </div>
        </div>
      )}
      {!detail && (
        <AnalysisSection
          analysis={props.analysis}
          loading={props.analysisLoading}
          error={props.analysisError}
          onRefresh={props.onRefreshAnalysis}
        />
      )}
      {props.error && !detail && (
        <div className="mt-6 rounded-2xl border border-[var(--border)] bg-[var(--surface)] p-4">
          <p role="alert" className="text-base text-[var(--up)]">
            取数失败：{props.error.message}
          </p>
          <button
            type="button"
            aria-label="重试取数"
            onClick={props.onRefresh}
            className="mt-3 rounded-xl bg-[var(--accent)] px-5 py-2 text-sm font-medium text-[var(--on-accent)]"
          >
            重试
          </button>
        </div>
      )}

      {detail && (
        <>
          <p className="pt-2 text-xs text-[var(--dim)]">
            {detail.fromCache ? "缓存数据" : "最新取数"} · 取数时间{" "}
            {fmtDateTime(detail.fetchedAt)}
            {detail.fromCache ? "，点「刷新」重新取数" : ""}
          </p>

          <nav
            aria-label="个股详情分组切换"
            className="mt-4 flex flex-wrap gap-2"
          >
            {DETAIL_TABS.map((tab) => (
              <TabButton
                key={tab.key}
                label={tab.label}
                active={detailTab === tab.key}
                tabKey={tab.key}
                onSelect={selectDetailTab}
              />
            ))}
          </nav>

          {detailTab === "overview" && (
          <>
          {/* 行情快照 */}
          <div className="mt-4 rounded-2xl border border-[var(--border)] bg-[var(--surface)] p-4">
            {detail.snapshot.error ? (
              <SectionError title="行情" error={detail.snapshot.error} />
            ) : snap ? (
              <>
                <div className="flex flex-wrap items-end gap-x-4 gap-y-1">
                  <span
                    className="num text-5xl font-bold leading-none"
                    style={{ color: changeColor(snap.priceChangeRatioPct) }}
                  >
                    {fmtPrice(snap.lastPrice)}
                  </span>
                  <span
                    className="num pb-1 text-lg font-medium"
                    style={{ color: changeColor(snap.priceChangeRatioPct) }}
                  >
                    {fmtSigned(snap.priceChange)} {fmtPct(snap.priceChangeRatioPct)}
                  </span>
                </div>
                <dl className="grid grid-cols-3 gap-x-3 gap-y-4 pt-5 sm:grid-cols-4">
                  <Metric label="今开" value={fmtPrice(snap.openPrice)} />
                  <Metric label="最高" value={fmtPrice(snap.highPrice)} />
                  <Metric label="最低" value={fmtPrice(snap.lowPrice)} />
                  <Metric label="昨收" value={fmtPrice(snap.prevPrice)} />
                  <Metric label="成交量" value={fmtVolume(snap.volume)} />
                  <Metric label="成交额" value={fmtTurnover(snap.turnover)} />
                </dl>
              </>
            ) : (
              <SectionError title="行情" error="接口未返回行情数据" />
            )}
            <SourceLine
              extra={
                detail.snapshot.timestamp
                  ? `数据时间 ${fmtDateTime(new Date(detail.snapshot.timestamp).toISOString())}`
                  : undefined
              }
            />
          </div>

          <VerdictCard
            analysis={props.analysis}
            loading={props.analysisLoading}
            error={props.analysisError}
            onRefresh={props.onRefreshAnalysis}
            onOpenAnalysis={openAnalysisTab}
          />
          </>
          )}

          {detailTab === "analysis" && (
          <AnalysisSection
            analysis={props.analysis}
            loading={props.analysisLoading}
            error={props.analysisError}
            onRefresh={props.onRefreshAnalysis}
            hideVerdict
          />
          )}

          {detailTab === "overview" && (
          <>
          {/* 估值 */}
          <Section title="估值" subtitle="最新估值快照">
            {refStock.assetType !== "fund-etf" && (
              <ValuationTierBanner
                valuation={detail.valuation}
                financial={detail.financial}
                analysis={props.analysis}
                analysisLoading={props.analysisLoading}
              />
            )}
            {refStock.assetType !== "fund-etf" && (
              <FairValueBlock
                analysis={props.analysis}
                analysisLoading={props.analysisLoading}
              />
            )}
            {refStock.assetType === "fund-etf" ? (
              <p className="text-sm leading-relaxed text-[var(--dim)]">
                ETF 不适用个股估值（PE/PB）。看它贵不贵主要看跟踪指数的估值和场内溢价率，Muse 分析里有定性说明。
              </p>
            ) : detail.valuation.error ? (
              <SectionError title="估值" error={detail.valuation.error} />
            ) : detail.valuation.item ? (
              <>
                <dl className="grid grid-cols-2 gap-x-3 gap-y-4 sm:grid-cols-3">
                  <Metric label="市盈率 PE (TTM)" value={fmtRatio(detail.valuation.item.peTtm)} big />
                  <Metric label="市盈率 PE (MRQ)" value={fmtRatio(detail.valuation.item.peMrq)} big />
                  <Metric label="市净率 PB (MRQ)" value={fmtRatio(detail.valuation.item.pbMrq)} big />
                  <Metric label="市销率 PS (TTM)" value={fmtRatio(detail.valuation.item.psTtm)} big />
                  <Metric label="市现率 PCF (TTM)" value={fmtRatio(detail.valuation.item.pcfTtm)} big />
                </dl>
                <p className="pt-4 text-xs leading-relaxed text-[var(--dim)]">
                  TTM 为最近连续 12 个月口径，MRQ 为最近一个已披露报告期口径。净利润或现金流为负时，PE / PCF 可能为负或为空，不宜直接按大小判断贵贱。
                </p>
              </>
            ) : (
              <SectionError title="估值" error="接口未返回该股票的估值数据" />
            )}
            <SourceLine
              extra={
                detail.valuation.timestamp
                  ? `数据时间 ${fmtDateTime(new Date(detail.valuation.timestamp).toISOString())}`
                  : undefined
              }
            />
          </Section>

          {/* 近一年走势 */}
          <Section title="近一年走势" subtitle="日 K · 前复权收盘价">
            {detail.history.error ? (
              <SectionError title="走势" error={detail.history.error} />
            ) : detail.history.bars.length > 1 ? (
              <PriceChart bars={detail.history.bars} />
            ) : (
              <SectionError title="走势" error="接口未返回足够的历史行情" />
            )}
            <SourceLine
              extra={
                detail.history.timestamp
                  ? `最新 K 线 ${fmtDate(new Date(detail.history.timestamp).toISOString())}`
                  : undefined
              }
            />
          </Section>

          {/* 稳健推荐与依据：估值与近一年走势下方，五项条件全满足才给分批关注 */}
          <RecommendationSection
            recommendation={detail.recommendation}
            loading={props.isLoading}
            analysisLoading={props.analysisLoading}
          />
          </>
          )}

          {/* 板块同行 / 股东户数 / 主营业务（来自 Muse 分析的 profile） */}
          {(detailTab === "sector" || detailTab === "company") && (
          <ProfileSections
            part={detailTab}
            refStock={refStock}
            valuationItem={detail.valuation.item}
            analysis={props.analysis}
            analysisLoading={props.analysisLoading}
          />
          )}

          {detailTab === "company" && (
          <>
          {/* 财务指标 */}
          <Section
            title="财务指标"
            subtitle={
              detail.financial.report
                ? `报告期 ${reportLabel(detail.financial.report)}`
                : undefined
            }
          >
            {refStock.assetType === "fund-etf" ? (
              <p className="text-sm leading-relaxed text-[var(--dim)]">
                ETF 不适用个股财报指标。成分股质量和跟踪误差请看基金定期报告。
              </p>
            ) : detail.financial.error ? (
              <SectionError title="财务指标" error={detail.financial.error} />
            ) : (
              <FinancialView financial={detail.financial} />
            )}
            <SourceLine
              extra={
                detail.financial.report
                  ? `报告期 ${reportLabel(detail.financial.report)}`
                  : undefined
              }
            />
          </Section>
          </>
          )}
        </>
      )}
    </section>
  );
});

// ---- valuation tier （低估 / 合理 / 偏高 / 高估） ----
// One judgment, two places: the badge in the 估值 section and the tier in
// Muse 分析 come from the same analysis field, so they never disagree.
// Before an analysis exists, a preliminary tier is derived from PE/PB and
// earnings growth and labeled as such; the analysis tier replaces it.

type ValuationTier = "低估" | "合理" | "偏高" | "高估" | "不适用";

const TIER_STYLE: Record<ValuationTier, { color: string; bg: string }> = {
  低估: { color: "var(--tier-low)", bg: "var(--tier-low-bg)" },
  合理: { color: "var(--tier-fair)", bg: "var(--tier-fair-bg)" },
  偏高: { color: "var(--tier-high)", bg: "var(--tier-high-bg)" },
  高估: { color: "var(--tier-over)", bg: "var(--tier-over-bg)" },
  不适用: { color: "var(--dim)", bg: "var(--surface-alt)" },
};

const TierBadge = memo(function TierBadge(props: {
  tier: ValuationTier | null;
  big?: boolean;
  small?: boolean;
}) {
  const style = props.tier
    ? TIER_STYLE[props.tier]
    : { color: "var(--dim)", bg: "var(--surface-alt)" };
  return (
    <span
      className={`inline-flex shrink-0 items-center rounded-full font-bold ${
        props.big
          ? "px-3.5 py-1.5 text-lg"
          : props.small
            ? "px-1.5 py-px text-[11px] leading-4"
            : "px-2.5 py-0.5 text-sm"
      }`}
      style={{ color: style.color, backgroundColor: style.bg }}
    >
      {props.tier ?? "暂无法判断"}
    </span>
  );
});

// Small tier badge next to the stock name in the holdings / watchlist
// lists. The tier itself is computed server-side (analysis tier when a
// cached Muse analysis exists, preliminary PE/PB/PEG tier otherwise,
// 不适用 for ETFs) and arrives with the home data, so the list renders
// immediately and badges fill in when the batch valuation snapshot
// lands. Preliminary badges carry a 「初」 mark; no tier yet (snapshot
// not fetched, or PE not meaningful) shows nothing rather than a
// placeholder that would shift the row.
const ListTierBadge = memo(function ListTierBadge(props: {
  tier: HomeStock["valuationTier"];
  source: HomeStock["valuationTierSource"];
}) {
  const { tier, source } = props;
  if (!tier) return null;
  const style = TIER_STYLE[tier];
  const label =
    source === "analysis"
      ? `估值${tier}（Muse 分析判断）`
      : source === "preliminary"
        ? `估值${tier}（初步判断，按 PE/PB 与增速，生成分析后以分析档位为准）`
        : "估值不适用（ETF）";
  return (
    <span
      role="img"
      aria-label={label}
      title={label}
      className="inline-flex shrink-0 items-center rounded-full px-1.5 py-px text-[11px] font-bold leading-4"
      style={{ color: style.color, backgroundColor: style.bg }}
    >
      {tier}
      {source === "preliminary" && (
        <span className="pl-0.5 font-normal opacity-70">初</span>
      )}
    </span>
  );
});

interface TierJudgment {
  tier: ValuationTier | null;
  basis: string;
  source: "analysis" | "preliminary";
}

// Analyses cached before the structured tier field used 便宜/偏贵/过贵;
// map those words onto the current tier names.
function tierFromText(text: string): ValuationTier | null {
  const match = text.match(/低估|便宜|(?<!不)合理|偏高|偏贵|高估|过贵|不适用/);
  if (!match) return null;
  const word = match[0];
  if (word === "便宜") return "低估";
  if (word === "偏贵") return "偏高";
  if (word === "过贵") return "高估";
  return word as ValuationTier;
}

function basisExcerpt(text: string): string {
  const sentences = text.split(/(?<=。)/).filter((s) => s.trim());
  let out = "";
  for (const sentence of sentences) {
    if (out && out.length + sentence.length > 120) break;
    out += sentence;
    if (out.length >= 60) break;
  }
  return out.trim() || text.slice(0, 120);
}

function judgmentFromAnalysis(a: Analysis): TierJudgment {
  const tier =
    a.valuationTier ?? tierFromText(a.valuation) ?? tierFromText(a.verdict);
  return {
    tier,
    basis: a.valuationBasis.trim() || basisExcerpt(a.valuation),
    source: "analysis",
  };
}

function indicatorValue(
  financial: Detail["financial"],
  ids: string[],
): number | null {
  for (const ability of financial.abilities) {
    for (const indicator of ability.indicators) {
      if (ids.includes(indicator.indexId) && indicator.value !== null) {
        const value = Number.parseFloat(indicator.value);
        if (Number.isFinite(value)) return value;
      }
    }
  }
  return null;
}

const TIER_ORDER: ValuationTier[] = ["低估", "合理", "偏高", "高估"];

// Preliminary tier before a Muse analysis exists. Calibrated standard
// (equity_research skill): PEG bands widened for A-shares — <1 低估倾向,
// 1-1.8 合理, 1.8-2.8 偏高, >2.8 高估. The old 0.8-1.2 "fair" band
// labeled most A-shares 高估. This preliminary read has no sector
// median, so it is labeled as such; the analysis (trading comps first)
// replaces it. Negative/unsustainable growth never forces a PEG or an
// automatic tier bump — it falls back to PE/PB absolute levels and says
// the sector comparison is still missing.
function preliminaryJudgment(
  detail: Pick<Detail, "valuation" | "financial">,
): TierJudgment | null {
  const item = detail.valuation.item;
  if (!item) return null;
  const pe = item.peTtm ?? item.peMrq;
  const peLabel = item.peTtm !== null ? "TTM" : "MRQ";
  const pb = item.pbMrq;
  const profitGrowth = indicatorValue(detail.financial, [
    "calculate_parent_holder_net_profit_yoy_growth_ratio",
    "net_profit_yoy_growth_ratio",
  ]);
  const report = detail.financial.report
    ? reportLabel(detail.financial.report)
    : null;
  const facts: string[] = [];
  if (pe !== null) facts.push(`PE(${peLabel}) ${pe.toFixed(1)} 倍`);
  if (pb !== null) facts.push(`PB ${pb.toFixed(1)} 倍`);
  if (profitGrowth !== null) {
    facts.push(
      `归母净利润同比 ${profitGrowth >= 0 ? "+" : ""}${profitGrowth.toFixed(1)}%${report ? `（${report}）` : ""}`,
    );
  }
  if (pe === null || pe <= 0) {
    return {
      tier: null,
      basis: `${facts.join("、") || "估值数据不全"}。净利润为负或 PE 不适用，要结合 PB/PS 与板块中位数判断，初步档位暂无法给出。`,
      source: "preliminary",
    };
  }
  let idx: number;
  let method: string;
  if (profitGrowth !== null && profitGrowth >= 5) {
    // Cap the growth fed into PEG: one-off spikes are not sustainable
    // growth and would make any PE look cheap.
    const sustainable = Math.min(profitGrowth, 40);
    const peg = pe / sustainable;
    idx = peg < 1 ? 0 : peg <= 1.8 ? 1 : peg <= 2.8 ? 2 : 3;
    method = `PEG 约 ${peg.toFixed(2)}（A 股分档：<1 低估、1–1.8 合理、1.8–2.8 偏高、>2.8 高估${profitGrowth > 40 ? "；增速异常高，已按 40% 可持续增速打折" : ""}）`;
  } else {
    idx = pe < 15 ? 0 : pe < 30 ? 1 : pe < 50 ? 2 : 3;
    method =
      profitGrowth !== null && profitGrowth < 0
        ? "增速为负不硬算 PEG，按 PE/PB 绝对水平初步看，缺板块对比"
        : "增速较低或缺失，按 PE 绝对水平初步看，缺板块对比";
  }
  if (pb !== null && pb >= 12 && idx < 2) idx = 2;
  if (pb !== null && pb <= 1.2 && pe <= 15) idx = 0;
  return {
    tier: TIER_ORDER[idx] ?? null,
    basis: `${facts.join("、")}，${method}，初步判断为${TIER_ORDER[idx] ?? ""}。`,
    source: "preliminary",
  };
}

const ValuationTierBanner = memo(function ValuationTierBanner(props: {
  valuation: Detail["valuation"];
  financial: Detail["financial"];
  analysis: Analysis | null;
  analysisLoading: boolean;
}) {
  const judgment = props.analysis
    ? judgmentFromAnalysis(props.analysis)
    : preliminaryJudgment(props);
  if (!judgment) return null;
  const bg = judgment.tier
    ? TIER_STYLE[judgment.tier].bg
    : "var(--surface-alt)";
  return (
    <div
      className="mb-4 flex items-start gap-3 rounded-xl p-3.5"
      style={{ backgroundColor: bg }}
      role="status"
      aria-label={`估值判断：${judgment.tier ?? "暂无法判断"}`}
    >
      <TierBadge tier={judgment.tier} big />
      <div className="min-w-0">
        <p className="min-h-10 text-sm leading-relaxed">{judgment.basis}</p>
        <p className="pt-1 text-xs text-[var(--dim)]">
          {judgment.source === "analysis"
            ? props.analysis && props.analysis.valuationStandard < 2
              ? props.analysisLoading
                ? "上一版分析（旧估值标准，偏严），正在按校准标准重新生成…"
                : "上一版分析（旧估值标准，偏严），点重新分析可按校准标准更新"
              : "Muse 分析判断（板块可比为主、PEG 校准），与分析标签的估值合理性一致"
            : props.analysisLoading
              ? "初步判断 · Muse 分析生成中，完成后以分析档位为准"
              : "初步判断 · 尚未生成 Muse 分析，生成后以分析档位为准"}
        </p>
      </div>
    </div>
  );
});

// ---- 稳健推荐与依据 (conservative recommendation + basis) ----
// Graded server-side from real technical indicators (MACD / Bollinger
// reclaim / 神奇九转 / volume / turnover rate / OBV / ATR / MAs from
// forward-adjusted daily bars; OBV/ATR are reference-only — the
// 2026-12-15 holdings retest did not validate their gain — never
// grading conditions),
// the last 5 days of notices, sector-board strength and the valuation
// tier above. 可分批关注 requires all five conditions; anything less
// is 等待确认/观望 with the missing conditions and trigger prices, and
// 高9/零轴上死叉 override to 谨慎/减仓警示. Every basis item shows its
// current value, judgment and backtest evidence — the reasoning is the
// product, not just the grade.
type Recommendation = NonNullable<Detail["recommendation"]>;

const GRADE_STYLE: Record<Recommendation["grade"], { color: string; bg: string }> = {
  可分批关注: { color: "var(--tier-low)", bg: "var(--tier-low-bg)" },
  等待确认: { color: "var(--tier-high)", bg: "var(--tier-high-bg)" },
  观望: { color: "var(--dim)", bg: "var(--surface-alt)" },
  "谨慎/减仓警示": { color: "var(--risk)", bg: "var(--risk-bg)" },
};

const BASIS_STATUS_STYLE: Record<
  Recommendation["basis"][number]["status"],
  { color: string; bg: string }
> = {
  满足: { color: "var(--tier-low)", bg: "var(--tier-low-bg)" },
  未满足: { color: "var(--dim)", bg: "var(--surface-alt)" },
  警示: { color: "var(--risk)", bg: "var(--risk-bg)" },
  参考: { color: "var(--tier-fair)", bg: "var(--tier-fair-bg)" },
  未知: { color: "var(--tier-high)", bg: "var(--tier-high-bg)" },
};

const RecommendationSection = memo(function RecommendationSection(props: {
  recommendation: Detail["recommendation"];
  loading: boolean;
  analysisLoading: boolean;
}) {
  const rec = props.recommendation;
  return (
    <Section
      title="稳健推荐与依据"
      subtitle="五项全满足才分批关注 · OBV/ATR 仅参考"
    >
      {!rec ? (
        <p
          role="status"
          className="flex min-h-[6rem] items-start gap-2 text-sm leading-relaxed text-[var(--dim)]"
        >
          {props.loading && <Spinner label="计算技术指标中" />}
          {props.loading
            ? "正在按前复权日K计算 MACD、布林线、神奇九转、量价、换手率、OBV、ATR 与均线，并核查近 5 日公告…"
            : "技术指标尚未取到，点上方「刷新」重新取数后这里会给出分级与逐项依据。"}
        </p>
      ) : (
        <>
          <div
            className="flex flex-wrap items-center gap-x-3 gap-y-2 rounded-xl p-3.5"
            style={{ backgroundColor: GRADE_STYLE[rec.grade].bg }}
            role="status"
            aria-label={`稳健推荐分级：${rec.grade}，五项条件满足 ${rec.satisfiedCount} 项`}
          >
            <span
              className="inline-flex shrink-0 items-center rounded-full px-3.5 py-1.5 text-lg font-bold"
              style={{
                color: GRADE_STYLE[rec.grade].color,
                backgroundColor: "var(--surface)",
              }}
            >
              {rec.grade}
            </span>
            <span className="num text-sm font-medium">
              条件满足 {rec.satisfiedCount}/{rec.totalConditions}
            </span>
            {rec.asOf && (
              <span className="num whitespace-nowrap text-xs text-[var(--dim)]">
                指标截至 {rec.asOf} 日K
                {props.analysisLoading ? " · 分析生成中" : ""}
              </span>
            )}
          </div>
          <p className="pt-3 text-base font-medium leading-relaxed">
            {rec.summary}
          </p>

          {rec.missing.length > 0 && (
            <div className="mt-4 rounded-xl border border-[var(--border)] bg-[var(--surface-alt)] p-3.5">
              <h3 className="text-sm font-semibold">
                还差什么条件 · 触发价位
              </h3>
              <ul className="list-disc space-y-1.5 pt-2 pl-5 text-sm leading-relaxed">
                {rec.missing.map((item) => (
                  <li key={item}>{item}</li>
                ))}
              </ul>
            </div>
          )}

          {rec.basis.length > 0 && (
            <>
              <h3 className="pt-5 text-sm font-semibold">
                推测依据（逐项：数值 → 判定 → 回测证据）
              </h3>
              <ul className="divide-y divide-[var(--border)]">
                {rec.basis.map((item) => (
                  <li key={item.label} className="py-3">
                    <div className="flex flex-wrap items-center gap-x-2 gap-y-1">
                      <span className="text-sm font-semibold">
                        {item.label}
                      </span>
                      <span
                        className="inline-flex shrink-0 items-center rounded-full px-2 py-0.5 text-xs font-bold"
                        style={{
                          color: BASIS_STATUS_STYLE[item.status].color,
                          backgroundColor: BASIS_STATUS_STYLE[item.status].bg,
                        }}
                      >
                        {item.status}
                      </span>
                    </div>
                    <p className="num pt-1 text-sm leading-relaxed">
                      {item.value}
                    </p>
                    <p className="pt-1 text-sm leading-relaxed text-[var(--dim)]">
                      {item.detail}
                    </p>
                  </li>
                ))}
              </ul>
            </>
          )}

          {rec.notices.length > 0 && (
            <div className="pt-2">
              <h3 className="text-sm font-semibold">近 5 日公告要点</h3>
              <ul className="space-y-1.5 pt-2 text-sm leading-relaxed">
                {rec.notices.map((notice) => (
                  <li
                    key={`${notice.date ?? ""}-${notice.title}`}
                    style={
                      notice.flagged ? { color: "var(--risk)" } : undefined
                    }
                  >
                    <span className="num text-[var(--dim)]">
                      {notice.date ?? ""}
                    </span>{" "}
                    {notice.title}
                    {notice.flagged ? "（命中利空关键词，需警惕）" : ""}
                  </li>
                ))}
              </ul>
            </div>
          )}

          <div className="mt-4 rounded-xl bg-[var(--surface-alt)] p-3.5">
            <p className="text-sm leading-relaxed">{rec.backtestNote}</p>
            <p className="pt-2 text-xs leading-relaxed text-[var(--dim)]">
              {rec.disclaimer}
            </p>
          </div>
          <SourceLine
            extra={
              rec.asOf
                ? `技术指标按同花顺前复权日K真实计算，截至 ${rec.asOf}`
                : undefined
            }
          />
        </>
      )}
    </Section>
  );
});

// ---- company profile: fair value / sector & peers / shareholders /
// main business. Structured fields from the Muse analysis (profile);
// each block carries its own source + date, and a block that could not
// be sourced says so instead of showing invented numbers.

type Profile = NonNullable<Analysis["profile"]>;

function rangeText(low: number | null, high: number | null, unit: string): string {
  if (low === null && high === null) return "--";
  if (low === null || high === null) return `${fmtRatio(low ?? high)}${unit}`;
  return `${fmtRatio(low)}–${fmtRatio(high)}${unit}`;
}

const FairValueBlock = memo(function FairValueBlock(props: {
  analysis: Analysis | null;
  analysisLoading: boolean;
}) {
  const fv = props.analysis?.profile?.fairValue ?? null;
  if (!fv) {
    return (
      <p className="min-h-[8.5rem] pb-4 text-sm leading-relaxed text-[var(--dim)]">
        {props.analysisLoading
          ? "合理估值区间生成中：Muse 正在结合盈利增速、ROE 与板块水平推导…"
          : "合理估值区间随 Muse 分析一并生成，生成后在这里标注合理 PE/PB 与合理股价区间。"}
      </p>
    );
  }
  if (fv.unavailableReason && fv.priceLow === null && fv.priceHigh === null) {
    return (
      <div className="mb-4 rounded-xl bg-[var(--surface-alt)] p-3.5">
        <h3 className="text-sm font-semibold">合理估值区间</h3>
        <p className="pt-1 text-sm leading-relaxed text-[var(--dim)]">
          暂时推导不出：{fv.unavailableReason}
        </p>
      </div>
    );
  }
  const low = fv.priceLow;
  const high = fv.priceHigh;
  const cur = fv.currentPrice;
  // The axis must cover BOTH the fair-value band and the current price,
  // with margin on each side, and every element (band, marker, labels)
  // is placed by its true value on that scale. (The old label row used
  // justify-between, which pinned the upper-bound label to the far
  // right even when the current price was above it — making an
  // overvalued price look like it sat inside the band.)
  let markerPct: number | null = null;
  let bandLeft = 0;
  let bandWidth = 100;
  if (low !== null && high !== null && high >= low) {
    const lo = Math.min(low, cur ?? low);
    const hi = Math.max(high, cur ?? high);
    const span = hi - lo || Math.max(Math.abs(hi) * 0.1, 1);
    const pad = span * 0.18;
    const scaleMin = lo - pad;
    const scaleMax = hi + pad;
    bandLeft = ((low - scaleMin) / (scaleMax - scaleMin)) * 100;
    bandWidth = ((high - low) / (scaleMax - scaleMin)) * 100;
    if (cur !== null) {
      markerPct = ((cur - scaleMin) / (scaleMax - scaleMin)) * 100;
    }
  }
  // Position status + colour, matching the valuation-tier badges:
  // below the band = 低估 green, inside = 合理 blue, above = 偏高
  // orange, more than 30% above the upper bound = 高估 red.
  let status: { text: string; color: string; bg: string } | null = null;
  if (low !== null && high !== null && cur !== null && high > 0) {
    if (cur < low) {
      const pct = low > 0 ? ((low - cur) / low) * 100 : 0;
      status = {
        text: `低于下限 ${pct.toFixed(1)}%`,
        color: "var(--tier-low)",
        bg: "var(--tier-low-bg)",
      };
    } else if (cur > high) {
      const pct = ((cur - high) / high) * 100;
      status =
        pct > 30
          ? {
              text: `高于上限 ${pct.toFixed(1)}%`,
              color: "var(--tier-over)",
              bg: "var(--tier-over-bg)",
            }
          : {
              text: `高于上限 ${pct.toFixed(1)}%`,
              color: "var(--tier-high)",
              bg: "var(--tier-high-bg)",
            };
    } else {
      status = {
        text: "在合理区间内",
        color: "var(--tier-fair)",
        bg: "var(--tier-fair-bg)",
      };
    }
  }
  const markerColor = status?.color ?? "var(--tier-fair)";
  // Band-end labels sit under their true tick positions; if the band is
  // compressed (current price far away) nudge them apart so the two
  // numbers never overlap on a phone-width track.
  let lowLabelPct = bandLeft;
  let highLabelPct = bandLeft + bandWidth;
  if (highLabelPct - lowLabelPct < 30) {
    const mid = (lowLabelPct + highLabelPct) / 2;
    lowLabelPct = Math.max(14, mid - 15);
    highLabelPct = Math.min(86, lowLabelPct + 30);
    lowLabelPct = Math.max(14, highLabelPct - 30);
  }
  return (
    <div className="mb-4 rounded-xl border border-[var(--border)] bg-[var(--surface-alt)] p-3.5">
      <div className="flex items-center justify-between gap-2">
        <h3 className="text-sm font-semibold">合理估值应该是什么</h3>
        {status && (
          <span
            className="shrink-0 rounded-full px-2 py-0.5 text-xs font-semibold"
            style={{ color: status.color, backgroundColor: status.bg }}
          >
            {status.text}
          </span>
        )}
      </div>
      <dl className="grid grid-cols-2 gap-x-3 gap-y-3 pt-3 sm:grid-cols-3">
        <Metric label="合理 PE" value={rangeText(fv.peLow, fv.peHigh, "倍")} />
        <Metric label="合理 PB" value={rangeText(fv.pbLow, fv.pbHigh, "倍")} />
        <Metric
          className="col-span-2 sm:col-span-1"
          label="合理股价区间"
          value={
            low !== null || high !== null
              ? `${fmtPrice(low)}–${fmtPrice(high)}元`
              : "--"
          }
        />
      </dl>
      {low !== null && high !== null && high >= low && (
        <div
          className="mt-4"
          role="img"
          aria-label={`合理股价区间 ${fmtPrice(low)} 到 ${fmtPrice(high)} 元${cur !== null ? `，当前价 ${fmtPrice(cur)} 元${status ? `，${status.text}` : ""}` : ""}`}
        >
          {/* Current-price label above the track, centred on the
              marker's true position (clamped so it never clips). */}
          <div className="relative h-5">
            {markerPct !== null && cur !== null && (
              <span
                className="num absolute bottom-0 -translate-x-1/2 whitespace-nowrap text-xs font-semibold"
                style={{
                  left: `clamp(46px, ${markerPct}%, calc(100% - 46px))`,
                  color: markerColor,
                }}
              >
                当前价 {fmtPrice(cur)} 元
              </span>
            )}
          </div>
          <div className="relative mt-1 h-2.5 rounded-full bg-[var(--border)]">
            <div
              className="absolute top-0 h-full rounded-full"
              style={{
                left: `${bandLeft}%`,
                width: `${bandWidth}%`,
                backgroundColor: "var(--tier-fair)",
                opacity: 0.55,
              }}
            />
            {markerPct !== null && cur !== null && (
              <div
                className="absolute top-1/2 h-4 w-4 -translate-x-1/2 -translate-y-1/2 rounded-full border-2"
                style={{
                  left: `${markerPct}%`,
                  backgroundColor: markerColor,
                  borderColor: "var(--surface)",
                  boxShadow: "0 1px 4px rgb(0 0 0 / 0.35)",
                }}
                title={`当前价 ${fmtPrice(cur)} 元`}
              />
            )}
          </div>
          {/* Band-end labels below the track at their true positions,
              so an above-band price visibly sits right of the upper
              bound (and a below-band price left of the lower bound). */}
          <div className="num relative mt-1.5 h-5 text-xs text-[var(--dim)]">
            <span
              className="absolute top-0 -translate-x-1/2 whitespace-nowrap"
              style={{ left: `clamp(42px, ${lowLabelPct}%, calc(100% - 42px))` }}
            >
              区间下限 {fmtPrice(low)}
            </span>
            <span
              className="absolute top-0 -translate-x-1/2 whitespace-nowrap"
              style={{ left: `clamp(38px, ${highLabelPct}%, calc(100% - 38px))` }}
            >
              上限 {fmtPrice(high)} 元
            </span>
          </div>
        </div>
      )}
      {fv.position && (
        <p className="pt-2 text-sm font-medium leading-relaxed">{fv.position}</p>
      )}
      {fv.basis && (
        <p className="pt-1 text-sm leading-relaxed text-[var(--dim)]">
          推导依据：{fv.basis}
        </p>
      )}
      <p className="pt-2 text-xs leading-relaxed text-[var(--dim)]">
        Muse 以板块可比为主、PEG 校准推导的估计区间，不是目标价承诺。所用行情、估值与财报数据由同花顺金融数据
        API 提供
        {props.analysis?.dataTime
          ? `（行情数据时间 ${props.analysis.dataTime}）`
          : ""}
        {props.analysis
          ? `，推导于 ${fmtDateTime(props.analysis.generatedAt)}`
          : ""}
        。
      </p>
    </div>
  );
});

function ProfileSourceLine(props: { source: string; asOf: string }) {
  if (!props.source && !props.asOf) return null;
  return (
    <p className="pt-4 text-xs leading-relaxed text-[var(--dim)]">
      {props.source ? `来源：${props.source}` : ""}
      {props.source && props.asOf ? " · " : ""}
      {props.asOf ? `数据日期：${props.asOf}` : ""}
    </p>
  );
}

const ProfileSections = memo(function ProfileSections(props: {
  part: "sector" | "company";
  refStock: StockRef;
  valuationItem: Detail["valuation"]["item"];
  analysis: Analysis | null;
  analysisLoading: boolean;
}) {
  const profile: Profile | null = props.analysis?.profile ?? null;
  const isEtf = props.refStock.assetType === "fund-etf";
  if (!profile) {
    return (
      <Section
        title={
          props.part === "sector"
            ? isEtf
              ? "跟踪指数与成分方向"
              : "所属板块与同行对比"
            : isEtf
              ? "成分方向与持有人户数"
              : "主营业务与股东户数"
        }
      >
        <p className="min-h-[6rem] text-sm leading-relaxed text-[var(--dim)]">
          {props.analysisLoading
            ? "Muse 正在查所属板块与同行对比、股东户数和营收构成，通常需要一两分钟…"
            : "随 Muse 分析一并生成：所属板块与同行对比、股东户数、公司主要靠什么营收。"}
        </p>
      </Section>
    );
  }
  const sector = profile.sector;
  const holders = profile.shareholders;
  const business = profile.mainBusiness;
  const selfItem = props.valuationItem;
  return (
    <>
      {props.part === "sector" && (
      <Section
        title={isEtf ? "跟踪指数与成分方向" : "所属板块与同行对比"}
        subtitle={sector?.industry || undefined}
      >
        {!sector || (sector.unavailableReason && !sector.industry) ? (
          <p className="text-sm leading-relaxed text-[var(--dim)]">
            板块资料查不到{sector?.unavailableReason ? `：${sector.unavailableReason}` : "。"}
          </p>
        ) : (
          <>
            {sector.concepts.length > 0 && (
              <ul className="flex flex-wrap gap-1.5 pb-3" aria-label="概念板块">
                {sector.concepts.map((concept) => (
                  <li
                    key={concept}
                    className="rounded-full bg-[var(--surface-alt)] px-2.5 py-1 text-xs"
                  >
                    {concept}
                  </li>
                ))}
              </ul>
            )}
            {(sector.sectorPeMedian !== null || sector.sectorPbMedian !== null) && (
              <dl className="grid grid-cols-2 gap-x-3 gap-y-4 sm:grid-cols-3">
                <Metric
                  label={`${sector.sectorName || "板块"} PE 中位数`}
                  value={
                    sector.sectorPeMedian !== null
                      ? `${fmtRatio(sector.sectorPeMedian)} 倍`
                      : "--"
                  }
                  big
                />
                <Metric
                  label={`${sector.sectorName || "板块"} PB 中位数`}
                  value={
                    sector.sectorPbMedian !== null
                      ? `${fmtRatio(sector.sectorPbMedian)} 倍`
                      : "--"
                  }
                  big
                />
                {sector.sectorSampleSize !== null && (
                  <Metric
                    label="中位数样本"
                    value={`${Math.round(sector.sectorSampleSize)} 只成分股`}
                    big
                  />
                )}
              </dl>
            )}
            {sector.comparison && (
              <p className="pt-3 text-base leading-relaxed">{sector.comparison}</p>
            )}
            {sector.peers.length > 0 && (
              <div className="pt-4">
                <h3 className="text-sm font-semibold text-[var(--dim)]">
                  代表性同行对比
                </h3>
                <table className="mt-2 w-full table-fixed text-sm">
                  <colgroup>
                    <col className="w-[46%]" />
                    <col className="w-[27%]" />
                    <col className="w-[27%]" />
                  </colgroup>
                  <thead>
                    <tr className="border-b border-[var(--border)] text-left text-xs text-[var(--dim)]">
                      <th scope="col" className="py-2 pr-2 font-medium">公司</th>
                      <th scope="col" className="py-2 pr-2 text-right font-medium">PE (TTM)</th>
                      <th scope="col" className="py-2 text-right font-medium">PB (MRQ)</th>
                    </tr>
                  </thead>
                  <tbody className="num">
                    {!isEtf && (
                      <tr
                        className="border-b border-[var(--border)] font-semibold"
                        style={{ color: "var(--accent)" }}
                      >
                        <td className="py-2 pr-2">
                          {props.refStock.name}（本股）
                        </td>
                        <td className="py-2 pr-2 text-right">
                          {fmtRatio(selfItem?.peTtm)}
                        </td>
                        <td className="py-2 text-right">
                          {fmtRatio(selfItem?.pbMrq)}
                        </td>
                      </tr>
                    )}
                    {sector.peers.map((peer) => (
                      <tr
                        key={`${peer.name}-${peer.thscode ?? ""}`}
                        className="border-b border-[var(--border)]"
                      >
                        <td className="py-2 pr-2">
                          {peer.name}
                          {peer.thscode ? (
                            <span className="pl-1 text-xs text-[var(--dim)]">
                              {peer.thscode}
                            </span>
                          ) : null}
                        </td>
                        <td className="py-2 pr-2 text-right">{fmtRatio(peer.peTtm)}</td>
                        <td className="py-2 text-right">{fmtRatio(peer.pbMrq)}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )}
            <ProfileSourceLine source={sector.source} asOf={sector.asOf} />
          </>
        )}
      </Section>

      )}
      {props.part === "company" && (
      <>
      <Section
        title={isEtf ? "成分方向" : "主营业务与营收构成"}
        subtitle={business?.period || undefined}
      >
        {!business || (!business.summary && business.unavailableReason) ? (
          <p className="text-sm leading-relaxed text-[var(--dim)]">
            营收构成查不到{business?.unavailableReason ? `：${business.unavailableReason}` : "。"}
          </p>
        ) : (
          <>
            {business.summary && (
              <p className="text-base leading-relaxed">{business.summary}</p>
            )}
            {business.revenueMix.length > 0 && (
              <ul className="pt-4" aria-label="收入构成">
                {business.revenueMix.map((item) => (
                  <li key={item.name} className="py-1.5">
                    <div className="flex items-baseline justify-between gap-3 text-sm">
                      <span>{item.name}</span>
                      <span className="num shrink-0 font-medium">
                        {item.sharePct !== null
                          ? `${item.sharePct.toFixed(1)}%`
                          : "--"}
                        {item.revenueText ? (
                          <span className="pl-2 font-normal text-[var(--dim)]">
                            {item.revenueText}
                          </span>
                        ) : null}
                      </span>
                    </div>
                    {item.sharePct !== null && (
                      <div className="mt-1.5 h-2.5 overflow-hidden rounded-full bg-[var(--surface-alt)]">
                        <div
                          className="h-full rounded-full"
                          style={{
                            width: `${Math.max(0, Math.min(100, item.sharePct))}%`,
                            backgroundColor: "var(--accent)",
                            opacity: 0.75,
                          }}
                        />
                      </div>
                    )}
                  </li>
                ))}
              </ul>
            )}
            {business.unavailableReason && (
              <p className="pt-3 text-sm leading-relaxed text-[var(--dim)]">
                {business.unavailableReason}
              </p>
            )}
            <ProfileSourceLine source={business.source} asOf={business.asOf} />
          </>
        )}
      </Section>
      <Section
        title={isEtf ? "持有人户数" : "股东户数"}
        subtitle={holders?.period || undefined}
      >
        {!holders || (holders.count === null && holders.unavailableReason) ? (
          <p className="text-sm leading-relaxed text-[var(--dim)]">
            股东户数查不到{holders?.unavailableReason ? `：${holders.unavailableReason}` : "。"}
          </p>
        ) : (
          <>
            <dl className="grid grid-cols-2 gap-x-3 gap-y-4 sm:grid-cols-3">
              <Metric label="最新股东户数" value={fmtHolderCount(holders.count)} big />
              <Metric label="上一期" value={fmtHolderCount(holders.prevCount)} big />
              <Metric
                label="环比变化"
                value={
                  holders.changePct !== null ? fmtPct(holders.changePct) : "--"
                }
                big
              />
            </dl>
            {holders.trend.length > 1 && (
              <ul className="pt-4" aria-label="股东户数趋势">
                {holders.trend.map((point) => {
                  const maxCount = Math.max(
                    ...holders.trend.map((p) => p.count),
                    1,
                  );
                  return (
                    <li
                      key={`${point.period}-${point.count}`}
                      className="flex items-center gap-3 py-1 text-sm"
                    >
                      <span className="w-28 shrink-0 text-[var(--dim)]">
                        {point.period}
                      </span>
                      <span className="h-2.5 flex-1 overflow-hidden rounded-full bg-[var(--surface-alt)]">
                        <span
                          className="block h-full rounded-full"
                          style={{
                            width: `${(point.count / maxCount) * 100}%`,
                            backgroundColor: "var(--tier-fair)",
                            opacity: 0.6,
                          }}
                        />
                      </span>
                      <span className="num w-24 shrink-0 text-right">
                        {fmtHolderCount(point.count)}
                      </span>
                    </li>
                  );
                })}
              </ul>
            )}
            {holders.interpretation && (
              <p className="pt-3 text-base leading-relaxed">
                {holders.interpretation}
              </p>
            )}
            <p className="pt-2 text-xs leading-relaxed text-[var(--dim)]">
              户数减少通常意味着筹码趋于集中，增加则趋于分散；只是参考信号，不能单独判断主力进出。
            </p>
            <ProfileSourceLine source={holders.source} asOf={holders.asOf} />
          </>
        )}
      </Section>

      </>
      )}
    </>
  );
});

function fmtHolderCount(value: number | null | undefined): string {
  if (value === null || value === undefined) return "--";
  if (Math.abs(value) >= 1e4) return `${(value / 1e4).toFixed(2)} 万户`;
  return `${Math.round(value)} 户`;
}

// One-line conclusion on the overview tab; the full text lives on the
// analysis tab so the overview stays scannable.
const VerdictCard = memo(function VerdictCard(props: {
  analysis: Analysis | null;
  loading: boolean;
  error: string | null;
  onRefresh: () => void;
  onOpenAnalysis: () => void;
}) {
  const a = props.analysis;
  return (
    <section className="mt-6 rounded-2xl border border-[var(--border)] bg-[var(--surface)] p-4">
      <div className="flex items-baseline justify-between gap-3">
        <h2 className="text-lg font-semibold">一句话结论</h2>
        <button
          type="button"
          aria-label="查看完整分析"
          onClick={props.onOpenAnalysis}
          className="shrink-0 text-sm text-[var(--dim)] underline underline-offset-4"
        >
          完整分析 →
        </button>
      </div>
      {a ? (
        <>
          <p className="min-h-12 pt-3 text-base font-medium leading-relaxed">{a.verdict}</p>
          {a.hasRisk && a.risks.length > 0 && (
            <button
              type="button"
              aria-label="查看风险点"
              onClick={props.onOpenAnalysis}
              className="mt-3 rounded-full px-3 py-1.5 text-sm font-bold"
              style={{ color: "var(--risk)", backgroundColor: "var(--risk-bg)" }}
            >
              有 {a.risks.length} 条风险点，点开分析查看
            </button>
          )}
          {(a.valuationStandard < 2 || a.frameworkVersion < 3) && (
            <p className="flex min-h-5 items-center gap-2 pt-3 text-sm leading-5 text-[var(--dim)]">
              {props.loading && <Spinner label="分析生成中" />}
              {props.loading
                ? "这是上一版分析，正在按精简版重新生成…"
                : "这是上一版分析，重新分析后按精简版更新。"}
            </p>
          )}
        </>
      ) : props.loading ? (
        <p
          role="status"
          className="flex min-h-[4.5rem] items-start gap-2 pt-3 text-sm leading-relaxed text-[var(--dim)]"
        >
          <Spinner label="分析生成中" />
          Muse 分析生成中：精简版六模块（战略、业务、财务、护城河、风险、估值），通常需要几分钟…
        </p>
      ) : props.error ? (
        <div className="pt-3">
          <p role="alert" className="text-sm text-[var(--up)]">
            分析生成失败：{props.error}
          </p>
          <button
            type="button"
            aria-label="重试生成分析"
            onClick={props.onRefresh}
            className="mt-3 rounded-xl bg-[var(--accent)] px-5 py-2 text-sm font-medium text-[var(--on-accent)]"
          >
            重试
          </button>
        </div>
      ) : (
        <div className="pt-3">
          <p className="text-sm text-[var(--dim)]">还没有 Muse 分析。</p>
          <button
            type="button"
            aria-label="生成分析"
            onClick={props.onRefresh}
            className="mt-3 rounded-xl bg-[var(--accent)] px-5 py-2 text-sm font-medium text-[var(--on-accent)]"
          >
            生成分析
          </button>
        </div>
      )}
    </section>
  );
});

const AnalysisSection = memo(function AnalysisSection(props: {
  analysis: Analysis | null;
  loading: boolean;
  error: string | null;
  onRefresh: () => void;
  hideVerdict?: boolean;
}) {
  const a = props.analysis;
  const blocks: [string, string][] = a
    ? a.bigNews || a.riskAnalysis
      ? [
          ["大新闻", a.bigNews],
          ["估值合理性", a.valuation],
          ["风险分析", a.riskAnalysis],
          ["走势背景", a.trendBrief],
        ].filter(([, text]) => text) as [string, string][]
      : [
          ["走势判断", a.trend],
          ["估值判断", a.valuation],
          ["财报质量", a.financial],
          ["资金与消息", a.capitalNews],
          ["结论", a.conclusion],
        ].filter(([, text]) => text) as [string, string][]
    : [];
  const tier = a ? judgmentFromAnalysis(a).tier : null;
  // Red-flag the risk section only when the analysis actually found a
  // risk worth flagging; "暂无明显风险" stays in normal colors.
  const noRiskText =
    !!a &&
    a.risks.length === 0 &&
    /暂无明显风险|无明显风险|没有明显风险|风险较低|风险不大/.test(a.riskAnalysis);
  const showRisk =
    !!a &&
    a.hasRisk &&
    !noRiskText &&
    (a.risks.length > 0 || a.riskAnalysis.trim() !== "");
  const hasRiskBlock = blocks.some(([title]) => title === "风险分析");
  // Six-module research (china_stock_research framework). When present it
  // replaces the legacy 大新闻/估值/风险 blocks; old cached analyses keep
  // the legacy layout until the framework regeneration lands.
  const research =
    a?.research && a.research.modules.length > 0 ? a.research : null;
  const riskList = a && a.risks.length > 0 && (
    <ul
      className="list-disc space-y-1 pl-5 pt-1 text-base leading-relaxed"
      style={showRisk ? { color: "var(--risk)" } : undefined}
    >
      {a.risks.map((risk) => (
        <li key={risk}>{risk}</li>
      ))}
    </ul>
  );
  return (
    <section className="mt-6 rounded-2xl border border-[var(--border)] bg-[var(--surface)] p-4">
      <div className="flex items-center justify-between gap-3">
        <h2 className="shrink-0 text-lg font-semibold">Muse 分析</h2>
        {/* Loading status in the header row, not a paragraph above the
            analysis: inserting/removing it shoved the whole text. */}
        <span
          role="status"
          className="min-w-0 flex-1 truncate text-right text-xs text-[var(--dim)]"
        >
          {props.loading
            ? a
              ? "正在重新分析，下方先显示上一版…"
              : "生成中，通常需要几分钟…"
            : ""}
        </span>
        <button
          type="button"
          aria-label="重新生成分析"
          disabled={props.loading}
          onClick={props.onRefresh}
          className="inline-flex w-20 shrink-0 items-center justify-end whitespace-nowrap text-sm text-[var(--dim)] underline underline-offset-4 disabled:opacity-60"
        >
          {props.loading ? (
            <span className="flex items-center gap-1.5 whitespace-nowrap">
              <Spinner label="分析生成中" /> 分析中…
            </span>
          ) : (
            "重新分析"
          )}
        </button>
      </div>
      {props.loading && !a && (
        <p
          role="status"
          className="flex min-h-[7rem] items-start gap-2 pt-3 text-sm leading-relaxed text-[var(--dim)]"
        >
          <Spinner label="分析生成中" />
          Muse 正在生成精简版六模块分析，并核对板块同行、股东户数和营收构成，通常需要几分钟…
        </p>
      )}
      {props.error && !a && (
        <div className="pt-3">
          <p role="alert" className="text-sm text-[var(--up)]">
            分析生成失败：{props.error}
          </p>
          <button
            type="button"
            aria-label="重试生成分析"
            onClick={props.onRefresh}
            className="mt-3 rounded-xl bg-[var(--accent)] px-5 py-2 text-sm font-medium text-[var(--on-accent)]"
          >
            重试
          </button>
        </div>
      )}
      {props.error && a && (
        <p role="alert" className="pt-3 text-sm text-[var(--up)]">
          重新分析失败：{props.error}，下方是上一版。
        </p>
      )}
      {a && (
        <>
          {!props.hideVerdict && (
            <p className="pt-3 text-base font-medium leading-relaxed">{a.verdict}</p>
          )}
          {research && (
            <>
              {research.companyType && (
                <p className="pt-3 text-sm leading-relaxed text-[var(--dim)]">
                  <span className="font-semibold text-[var(--text)]">
                    公司类型：{research.companyType}
                  </span>
                </p>
              )}
              {research.modules.map((mod, i) => {
                const isRisk = mod.key === "risk" && showRisk;
                return (
                  <div
                    key={mod.key}
                    className={
                      isRisk ? "mt-4 rounded-xl border p-3.5" : "pt-4"
                    }
                    style={
                      isRisk
                        ? {
                            backgroundColor: "var(--risk-bg)",
                            borderColor: "var(--risk-border)",
                          }
                        : undefined
                    }
                  >
                    <div className="flex items-center gap-2">
                      <h3
                        className={
                          isRisk
                            ? "text-base font-bold"
                            : "text-base font-semibold"
                        }
                        style={isRisk ? { color: "var(--risk)" } : undefined}
                      >
                        {i + 1}. {mod.title}
                      </h3>
                      {mod.key === "valuation" && tier && (
                        <TierBadge tier={tier} />
                      )}
                    </div>
                    {mod.facts.length > 0 && (
                      <ul className="list-disc space-y-1 pl-5 pt-1.5 text-base leading-relaxed">
                        {mod.facts.slice(0, 3).map((fact) => (
                          <li key={fact}>{fact}</li>
                        ))}
                      </ul>
                    )}
                    {mod.interpretation && (
                      <p className="pt-1.5 text-base leading-relaxed">
                        {mod.interpretation}
                      </p>
                    )}
                  </div>
                );
              })}
            </>
          )}
          {!research && blocks.map(([title, text]) => {
            if (title === "风险分析" && showRisk) {
              return (
                <div
                  key={title}
                  className="mt-4 rounded-xl border p-3.5"
                  style={{
                    backgroundColor: "var(--risk-bg)",
                    borderColor: "var(--risk-border)",
                  }}
                >
                  <h3
                    className="text-base font-bold"
                    style={{ color: "var(--risk)" }}
                  >
                    风险分析
                  </h3>
                  <p className="pt-1 text-base leading-relaxed">{text}</p>
                  {riskList && (
                    <>
                      <h4
                        className="pt-3 text-sm font-bold"
                        style={{ color: "var(--risk)" }}
                      >
                        风险点
                      </h4>
                      {riskList}
                    </>
                  )}
                </div>
              );
            }
            return (
              <div key={title} className="pt-4">
                <div className="flex items-center gap-2">
                  <h3 className="text-sm font-semibold text-[var(--dim)]">
                    {title}
                  </h3>
                  {(title === "估值合理性" || title === "估值判断") && tier && (
                    <TierBadge tier={tier} />
                  )}
                </div>
                <p className="pt-1 text-base leading-relaxed">{text}</p>
              </div>
            );
          })}
          {!research && !hasRiskBlock && riskList && (
            <div
              className={
                showRisk ? "mt-4 rounded-xl border p-3.5" : "pt-4"
              }
              style={
                showRisk
                  ? {
                      backgroundColor: "var(--risk-bg)",
                      borderColor: "var(--risk-border)",
                    }
                  : undefined
              }
            >
              <h3
                className={
                  showRisk
                    ? "text-base font-bold"
                    : "text-sm font-semibold text-[var(--dim)]"
                }
                style={showRisk ? { color: "var(--risk)" } : undefined}
              >
                风险点
              </h3>
              {riskList}
            </div>
          )}
          <p className="pt-4 text-xs leading-relaxed text-[var(--dim)]">
            分析生成于 {fmtDateTime(a.generatedAt)}
            {a.dataTime ? ` · 行情数据时间 ${a.dataTime}` : ""}
            ，数据来自同花顺金融数据 API 与公开来源；估值按板块可比为主、PEG
            校准判断。仅供参考，不构成投资建议。
          </p>
        </>
      )}
    </section>
  );
});

function Section(props: { title: string; subtitle?: string; children: ReactNode }) {
  return (
    <section className="mt-6 rounded-2xl border border-[var(--border)] bg-[var(--surface)] p-4">
      <div className="flex flex-wrap items-baseline gap-x-3 pb-4">
        <h2 className="text-lg font-semibold">{props.title}</h2>
        {props.subtitle && (
          <span className="text-sm text-[var(--dim)]">{props.subtitle}</span>
        )}
      </div>
      {props.children}
    </section>
  );
}

function SourceLine({ extra }: { extra?: string }) {
  return (
    <p className="pt-4 text-xs text-[var(--dim)]">
      数据由同花顺金融数据 API 提供{extra ? ` · ${extra}` : ""}
    </p>
  );
}

function SectionError({ title, error }: { title: string; error: string }) {
  return (
    <p role="alert" className="text-sm leading-relaxed text-[var(--up)]">
      {title}数据获取失败：{error}。可以点上方「刷新」重试。
    </p>
  );
}

const Metric = memo(function Metric(props: {
  label: string;
  value: string;
  big?: boolean;
  className?: string;
}) {
  return (
    <div className={props.className}>
      <dt className="truncate text-xs text-[var(--dim)]">{props.label}</dt>
      <dd
        className={`num truncate whitespace-nowrap pt-1 font-semibold tracking-tight ${props.big ? "text-2xl" : "text-[15px] leading-6"}`}
      >
        {props.value}
      </dd>
    </div>
  );
});

type Bar = Detail["history"]["bars"][number];

const PriceChart = memo(function PriceChart({ bars }: { bars: Bar[] }) {
  const points = useMemo(
    () =>
      bars.filter(
        (bar): bar is Bar & { close: number } => bar.close !== null,
      ),
    [bars],
  );
  const [inspect, setInspect] = useState<number | null>(null);
  if (points.length < 2) {
    return <SectionError title="走势" error="历史收盘价数据不足" />;
  }
  const closes = points.map((p) => p.close);
  const min = Math.min(...closes);
  const max = Math.max(...closes);
  const first = points[0] as Bar & { close: number };
  const last = points[points.length - 1] as Bar & { close: number };
  const periodPct = ((last.close - first.close) / first.close) * 100;
  const up = periodPct >= 0;
  const color = up ? "var(--up)" : "var(--down)";

  const W = 720;
  const H = 240;
  const PAD = 8;
  const span = max - min || 1;
  const x = (i: number) => PAD + (i / (points.length - 1)) * (W - PAD * 2);
  const y = (v: number) => PAD + (1 - (v - min) / span) * (H - PAD * 2);
  const line = points
    .map((p, i) => `${i === 0 ? "M" : "L"}${x(i).toFixed(1)},${y(p.close).toFixed(1)}`)
    .join(" ");
  const area = `${line} L${x(points.length - 1).toFixed(1)},${H} L${x(0).toFixed(1)},${H} Z`;

  const shown =
    inspect !== null ? (points[inspect] ?? last) : last;
  const shownIndex = inspect !== null ? inspect : points.length - 1;

  function onPointer(event: PointerEvent<SVGSVGElement>) {
    const rect = event.currentTarget.getBoundingClientRect();
    const ratio = (event.clientX - rect.left) / rect.width;
    const index = Math.round(ratio * (points.length - 1));
    setInspect(Math.max(0, Math.min(points.length - 1, index)));
  }

  return (
    <div>
      <div className="flex min-h-12 flex-wrap items-baseline gap-x-4 gap-y-1 pb-2 sm:min-h-6">
        <span className="num whitespace-nowrap text-sm text-[var(--dim)]">
          {fmtDate(new Date(shown.dateMs).toISOString())} 收盘
        </span>
        <span className="num inline-block min-w-[4.5rem] whitespace-nowrap text-xl font-semibold">
          {fmtPrice(shown.close)}
        </span>
        <span className="whitespace-nowrap text-sm text-[var(--dim)]">
          近一年{" "}
          <span className="num font-medium" style={{ color }}>
            {fmtPct(periodPct)}
          </span>
        </span>
        <span className="num whitespace-nowrap text-sm text-[var(--dim)]">
          高 {fmtPrice(max)} · 低 {fmtPrice(min)}
        </span>
      </div>
      <svg
        viewBox={`0 0 ${W} ${H}`}
        className="block h-44 w-full touch-pan-y sm:h-56"
        role="img"
        aria-label={`近一年收盘价走势，从 ${fmtPrice(first.close)} 到 ${fmtPrice(last.close)}，涨跌幅 ${fmtPct(periodPct)}。在图上滑动可查看每根日 K 的收盘价。`}
        onPointerDown={onPointer}
        onPointerMove={(event) => {
          if (event.buttons > 0 || event.pointerType === "mouse") {
            onPointer(event);
          }
        }}
        onPointerLeave={() => setInspect(null)}
      >
        <path d={area} fill={color} opacity={0.12} />
        <path
          d={line}
          fill="none"
          stroke={color}
          strokeWidth={2.5}
          vectorEffect="non-scaling-stroke"
        />
        <line
          x1={x(shownIndex)}
          x2={x(shownIndex)}
          y1={0}
          y2={H}
          stroke="var(--dim)"
          strokeWidth={1}
          strokeDasharray="4 4"
          vectorEffect="non-scaling-stroke"
        />
        <circle
          cx={x(shownIndex)}
          cy={y(shown.close)}
          r={5}
          fill={color}
          stroke="var(--surface)"
          strokeWidth={2}
          vectorEffect="non-scaling-stroke"
        />
      </svg>
      <div className="num flex justify-between pt-1 text-xs text-[var(--dim)]">
        <span>{fmtDate(new Date(first.dateMs).toISOString())}</span>
        <span>
          {fmtDate(
            new Date(
              (points[Math.floor(points.length / 2)] as Bar).dateMs,
            ).toISOString(),
          )}
        </span>
        <span>{fmtDate(new Date(last.dateMs).toISOString())}</span>
      </div>
      <p className="pt-2 text-xs text-[var(--dim)]">
        共 {points.length} 根日 K，前复权。在图上滑动查看每日收盘价。
      </p>
    </div>
  );
});

const ABILITY_NAMES: Record<string, string> = {
  growth: "成长能力",
  profitability: "盈利能力",
  solvency: "偿债能力",
  operation: "营运能力",
  "cash-flow": "现金流",
};

// index_id -> [中文名, 单位]
const INDICATOR_NAMES: Record<string, [string, string]> = {
  calculate_operating_income_yoy_growth_ratio: ["营业收入同比增长率", "%"],
  operating_income_yoy_growth_ratio: ["营业收入同比增长率", "%"],
  calculate_parent_holder_net_profit_yoy_growth_ratio: ["归母净利润同比增长率", "%"],
  net_profit_yoy_growth_ratio: ["净利润同比增长率", "%"],
  calculate_operating_profit_yoy_growth_ratio: ["营业利润同比增长率", "%"],
  operating_profit_yoy_growth_ratio: ["营业利润同比增长率", "%"],
  total_assets_growth_ratio: ["总资产增长率", "%"],
  sale_gross_margin: ["销售毛利率", "%"],
  sale_net_interest_ratio: ["销售净利率", "%"],
  index_weighted_avg_roe: ["净资产收益率 ROE", "%"],
  index_deduct_weighted_avg_roe: ["扣非加权净资产收益率", "%"],
  total_assets_net_ratio: ["总资产收益率", "%"],
  current_ratio: ["流动比率", ""],
  quick_ratio: ["速动比率", ""],
  assets_debt_ratio: ["资产负债率", "%"],
  cash_ratio: ["现金比率", "%"],
  earned_interest_multiple: ["已获利息倍数", "倍"],
  long_term_debt_equity_ratio: ["长期负债权益比率", ""],
  total_assets_turnover_ratio: ["总资产周转率", "次"],
  inventory_turnover_ratio: ["存货周转率", "次"],
  current_assets_turnover_ratio: ["流动资产周转率", "次"],
  receive_account_turnover_ratio: ["应收账款周转率", "次"],
  cash_operating_index: ["现金营运指数", ""],
  operating_cash_flow_net_divide_income: ["销售现金比率", "%"],
  net_profit_cash_content: ["净利润现金含量", "%"],
  operating_cash_net_yoy_growth_ratio: ["现金流量净额增长率", "%"],
  cash_meet_invest_ratio: ["现金满足投资比率", ""],
};

const SUMMARY_IDS: { label: string; ids: string[] }[] = [
  {
    label: "营收同比",
    ids: [
      "calculate_operating_income_yoy_growth_ratio",
      "operating_income_yoy_growth_ratio",
    ],
  },
  {
    label: "净利润同比",
    ids: [
      "calculate_parent_holder_net_profit_yoy_growth_ratio",
      "net_profit_yoy_growth_ratio",
    ],
  },
  { label: "ROE", ids: ["index_weighted_avg_roe"] },
  { label: "销售毛利率", ids: ["sale_gross_margin"] },
  { label: "销售净利率", ids: ["sale_net_interest_ratio"] },
  { label: "资产负债率", ids: ["assets_debt_ratio"] },
];

const FinancialView = memo(function FinancialView({
  financial,
}: {
  financial: Detail["financial"];
}) {
  const flat = new Map<string, string | null>();
  for (const ability of financial.abilities) {
    for (const indicator of ability.indicators) {
      flat.set(indicator.indexId, indicator.value);
    }
  }
  if (flat.size === 0) {
    return <SectionError title="财务指标" error="该报告期接口未返回指标" />;
  }
  return (
    <div>
      <dl className="grid grid-cols-2 gap-x-3 gap-y-4 sm:grid-cols-3">
        {SUMMARY_IDS.map(({ label, ids }) => {
          const id = ids.find((candidate) => flat.has(candidate));
          const value = id ? flat.get(id) : null;
          const unit = id ? (INDICATOR_NAMES[id]?.[1] ?? "") : "";
          return (
            <Metric
              key={label}
              label={label}
              value={fmtIndicator(value ?? null, unit)}
              big
            />
          );
        })}
      </dl>
      {financial.abilities.map((ability) => (
        <div key={ability.ability} className="pt-6">
          <h3 className="text-base font-semibold">
            {ABILITY_NAMES[ability.ability] ?? ability.ability}
          </h3>
          <dl className="grid grid-cols-2 gap-x-3 gap-y-3 pt-3">
            {ability.indicators.map((indicator) => {
              const [name, unit] = INDICATOR_NAMES[indicator.indexId] ?? [
                indicator.indexId,
                "",
              ];
              return (
                <div
                  key={indicator.indexId}
                  className="flex items-baseline justify-between gap-2 border-b border-[var(--border)] pb-2"
                >
                  <dt className="text-sm text-[var(--dim)]">{name}</dt>
                  <dd className="num shrink-0 text-sm font-medium">
                    {fmtIndicator(indicator.value, unit)}
                  </dd>
                </div>
              );
            })}
          </dl>
        </div>
      ))}
      <p className="pt-4 text-xs leading-relaxed text-[var(--dim)]">
        「--」表示接口未披露该指标。同比增速为与上年同期相比，ROE 为加权平均净资产收益率。
      </p>
    </div>
  );
});

// ---- formatting ----

function changeColor(value: number | null | undefined): string {
  if (value === null || value === undefined || value === 0) return "var(--flat)";
  return value > 0 ? "var(--up)" : "var(--down)";
}

function fmtPrice(value: number | null | undefined): string {
  if (value === null || value === undefined) return "--";
  return Math.abs(value) < 1 ? value.toFixed(3) : value.toFixed(2);
}

function fmtSigned(value: number | null | undefined): string {
  if (value === null || value === undefined) return "--";
  return `${value > 0 ? "+" : ""}${value.toFixed(2)}`;
}

function fmtPct(value: number | null | undefined): string {
  if (value === null || value === undefined) return "--";
  return `${value > 0 ? "+" : ""}${value.toFixed(2)}%`;
}

function fmtRatio(value: number | null | undefined): string {
  if (value === null || value === undefined) return "--";
  return value.toFixed(2);
}

function fmtVolume(value: number | null | undefined): string {
  if (value === null || value === undefined) return "--";
  if (Math.abs(value) >= 1e8) return `${(value / 1e8).toFixed(2)}亿股`;
  if (Math.abs(value) >= 1e4) return `${(value / 1e4).toFixed(2)}万股`;
  return `${value}股`;
}

function fmtTurnover(value: number | null | undefined): string {
  if (value === null || value === undefined) return "--";
  if (Math.abs(value) >= 1e8) return `${(value / 1e8).toFixed(2)}亿元`;
  if (Math.abs(value) >= 1e4) return `${(value / 1e4).toFixed(2)}万元`;
  return `${value.toFixed(2)}元`;
}

function fmtIndicator(value: string | null, unit: string): string {
  if (value === null) return "--";
  const numValue = Number(value);
  if (!Number.isFinite(numValue)) return value;
  const text =
    Math.abs(numValue) >= 100
      ? numValue.toFixed(1)
      : numValue.toFixed(2);
  return unit ? `${text}${unit}` : text;
}

function exchangeName(exchange: string | null): string {
  if (exchange === "SH") return "上交所";
  if (exchange === "SZ") return "深交所";
  if (exchange === "BJ") return "北交所";
  return exchange ?? "";
}

function reportLabel(report: string): string {
  const [year, quarter] = report.split("-");
  const names: Record<string, string> = {
    "1": "一季报",
    "2": "中报",
    "3": "三季报",
    "4": "年报",
  };
  return `${year}年${names[quarter ?? ""] ?? report}`;
}

// Formatters are constructed once; building Intl.DateTimeFormat per row
// per render is needlessly expensive on phones.
const dateTimeFmt = new Intl.DateTimeFormat("zh-CN", {
  timeZone: "Asia/Shanghai",
  month: "numeric",
  day: "numeric",
  hour: "2-digit",
  minute: "2-digit",
  hour12: false,
});
const timeFmt = new Intl.DateTimeFormat("zh-CN", {
  timeZone: "Asia/Shanghai",
  hour: "2-digit",
  minute: "2-digit",
  hour12: false,
});
const dateFmt = new Intl.DateTimeFormat("zh-CN", {
  timeZone: "Asia/Shanghai",
  year: "numeric",
  month: "numeric",
  day: "numeric",
});

function fmtDateTime(iso: string): string {
  return dateTimeFmt.format(new Date(iso));
}

function fmtTime(iso: string): string {
  return timeFmt.format(new Date(iso));
}

function fmtDate(iso: string): string {
  return dateFmt.format(new Date(iso));
}
