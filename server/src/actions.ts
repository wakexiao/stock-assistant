// 炒股小助手 actions. Market data comes from the 同花顺金融数据 API, except
// list/header prices, which poll Sina's public quote endpoint for
// near-real-time updates (see getRealtimeQuotes; 同花顺 cache is the
// fallback), and the 国家队资金 card, which sums the SSE/SZSE public
// daily ETF share disclosures server-side (see getNationalTeamEtf). The
// credential lives in Muse secure storage behind a helper only the user's
// agent can run, so fetches go through ctx.agent.spawnTask: the agent runs a
// generated script that calls the helper and saves the real payload back
// through the save actions. Results are cached in ctx.db to spare the daily
// API quota (search 24h, detail 10min, favorite prices 5min).
import {
defineAction,
z,
type ActionsModule,
type Ctx,
} from "@hatch/space-sdk";
import { and, count, desc, eq, inArray, max } from "drizzle-orm";
import * as schema from "./schema";

const DETAIL_CACHE_MS = 10 * 60 * 1000;
const FAVORITE_FRESH_MS = 5 * 60 * 1000;
// Valuation snapshot freshness for the list tier badges. PE/PB move with
// price, but the badge only needs the right band; the snapshot rides the
// price-refresh job (one extra batched call) and is re-fetched when older
// than this, or missing entirely.
const VALUATION_FRESH_MS = 6 * 60 * 60 * 1000;
const SEARCH_CACHE_MS = 24 * 60 * 60 * 1000;
const JOB_STALE_MS = 10 * 60 * 1000;
const ANALYSIS_FRESH_MS = 12 * 60 * 60 * 1000;
// Sector board （热门板块涨跌） freshness (2026-12-15, user request:
// 非开盘且已是最新收盘就不要再取数，省同花顺额度）. Judged per market:
// while a market is in session its group is today's intraday moves and
// the cache is 5 minutes; outside the session, once the cached group is
// the latest completed close it stays fresh indefinitely — over the
// evening, the weekend, and the next pre-open — until that market next
// opens or a newer close exists. A refetch happens only when a market
// enters its session, when its cached close predates the latest
// completed session, or when the cached group is unusable (fetch
// failure, retried at most every SECTOR_FRESH_MS in the same session
// phase). Manual 刷新 (force) always refetches.
const SECTOR_FRESH_MS = 3 * 60 * 60 * 1000;
const SECTOR_INTRADAY_FRESH_MS = 5 * 60 * 1000;
// Grace after an open/close before a fetch result proves the session
// really did not happen (holiday) or its close is final, absorbing
// provider lag right at the boundary. Also the retry window after an
// in-session fetch that still returned yesterday's close (holiday or
// provider lag): serve it briefly instead of looping fetch jobs, then
// try again.
const SECTOR_BOUNDARY_GRACE_MIN = 15;
// Valuation methodology version. v1 used PEG 0.8-1.2 as "fair", which
// labeled most A-shares 高估. v2 (equity_research skill, adapted from
// anthropics/financial-services): trading comps vs sector median/peers
// first, PEG bands widened for A-shares (<1 / 1-1.8 / 1.8-2.8 / >2.8),
// tier from price vs the fair-value range. Analyses saved under an older
// version regenerate on open instead of being served as fresh.
const VALUATION_STANDARD_VERSION = 2;
// Analysis framework version. v1 was 大新闻 / 估值合理性 / 风险分析 only.
// v2 (2026-12-15, user request) adopts the china_stock_research framework
// (adapted from spikehongg/china-stock-research-skills, MIT): judge the
// company type / overlay first, then six modules （战略转型、业务拆解与订单
// 质量、财务健康、行业竞争与护城河、风险预警与催化剂、估值策略）, each split
// into 事实 / 解读 / 待验证问题 with sources and dates. Valuation tier and
// fair-value range still follow the calibrated standard above. Analyses
// cached under v1 regenerate on open (old copy stays visible meanwhile).
// v3 (2026-12-15, user request: 数据太冗余，精简一点，不确定的点不用标注):
// concise edition — each module keeps only its 1-3 key points, no
// 待验证问题 / uncertainty labels, no repeated numbers or long source
// lists (key figures keep just their date), roughly half the length.
// Verdict-first, red risk highlight, tier + fair-value range unchanged.
// v2 caches regenerate on open; saveAnalysis also strips openQuestions
// and caps facts so the concise shape holds even if the agent over-writes.
const ANALYSIS_FRAMEWORK_VERSION = 3;
const HELPER =
  "~/workspace/custom-connectors/custom.tonghuashun-finance-3/bin/hithink.py";

// The user's holdings, confirmed from their 2026-12-14 screenshot. Seeded
// once (meta flag); afterwards the user adds/removes holdings in the UI.
const INITIAL_HOLDINGS: StockRef[] = [
  { thscode: "000049.SZ", ticker: "000049", name: "德赛电池", exchange: "SZ", assetType: "a-share" },
  { thscode: "000063.SZ", ticker: "000063", name: "中兴通讯", exchange: "SZ", assetType: "a-share" },
  { thscode: "000568.SZ", ticker: "000568", name: "泸州老窖", exchange: "SZ", assetType: "a-share" },
  { thscode: "000858.SZ", ticker: "000858", name: "五粮液", exchange: "SZ", assetType: "a-share" },
  { thscode: "159740.SZ", ticker: "159740", name: "恒生科技ETF大成", exchange: "SZ", assetType: "fund-etf" },
  { thscode: "300015.SZ", ticker: "300015", name: "爱尔眼科", exchange: "SZ", assetType: "a-share" },
  { thscode: "600438.SH", ticker: "600438", name: "通威股份", exchange: "SH", assetType: "a-share" },
  { thscode: "600887.SH", ticker: "600887", name: "伊利股份", exchange: "SH", assetType: "a-share" },
  { thscode: "601390.SH", ticker: "601390", name: "中国中铁", exchange: "SH", assetType: "a-share" },
  { thscode: "601669.SH", ticker: "601669", name: "中国电建", exchange: "SH", assetType: "a-share" },
];

const stockRef = z.object({
  thscode: z.string().regex(/^\d{6}\.(SH|SZ|BJ)$/),
  ticker: z.string().min(1).max(12),
  name: z.string().min(1).max(40),
  exchange: z.string().max(8).nullable(),
  assetType: z.string().max(16).default("a-share"),
});
type StockRef = z.infer<typeof stockRef>;

const num = z.number().nullable();

const searchItem = stockRef.extend({ listDate: z.string().nullable() });

// Technical indicators for the 稳健推荐与依据 module (2026-12-15, user
// request: recommendations must be conservative and show their basis).
// Computed by the detail fetch script from 同花顺前复权日K (400 calendar
// days) with exactly the formulas in
// ~/workspace/custom-skills/technical_analysis/scripts/ta.py: MACD
// 12/26/9 EMA seeded with the first close, Bollinger 20/2 with
// population SD, TD sequential （神奇九转） close vs 4 days ago, volume
// ratio vs the prior 5 days excluding today, turnover rate （换手率：
// float shares ≈ float_market_cap / last_price from the auction
// snapshot, daily volume / float shares, today vs 60-day mean), OBV
// 10-day trend and ATR(14) vs the prior 14 days (both reference-only:
// the 2026-12-15 holdings retest did not validate any gain, see the
// grading comment below; never grading conditions).
// Extended with the
// backtest-calibrated events the grading needs: 跌破布林下轨后 5 个交易日
// 内收回轨内 (confirmation entry), deviation from MA60, distance from
// the 60-day high, and the last MACD cross with its DIF (to tell a
// 零轴上死叉 from a 零轴下死叉）. Notices are the latest 同花顺公告 titles;
// the server screens the last 5 calendar days for major negatives.
// Null on detail rows cached before this module existed (getStockDetail
// refetches those instead of serving them as fresh).
const technicalPayload = z.object({
  error: z.string().nullable().default(null),
  // Last bar date (Asia/Shanghai); intraday this is today's unclosed bar.
  date: z.string().nullable().default(null),
  close: num.default(null),
  bars: z.number().default(0),
  ma5: num.default(null),
  ma10: num.default(null),
  ma20: num.default(null),
  ma60: num.default(null),
  ma120: num.default(null),
  // (close / MA60 - 1) * 100; below -10 is the deep-deviation filter.
  deviationMa60Pct: num.default(null),
  // (close / 60-day high - 1) * 100, negative below the high.
  dist60dHighPct: num.default(null),
  high60: num.default(null),
  low60: num.default(null),
  chg5dPct: num.default(null),
  chg20dPct: num.default(null),
  macd: z.object({
    dif: num.default(null),
    dea: num.default(null),
    hist: num.default(null),
    histPrev: num.default(null),
    zeroAxis: z.enum(["上方", "下方"]).nullable().default(null),
    lastCrossType: z.enum(["金叉", "死叉"]).nullable().default(null),
    lastCrossDate: z.string().nullable().default(null),
    lastCrossTradingDaysAgo: num.default(null),
    lastCrossDif: num.default(null),
  }),
  bollinger: z.object({
    upper: num.default(null),
    mid: num.default(null),
    lower: num.default(null),
    bandwidthPct: num.default(null),
    pctB: num.default(null),
    belowLower: z.boolean().default(false),
    // Confirmation entry: broke below the lower band and closed back
    // inside within 5 trading days, the reclaim within the last 5
    // trading days and price still inside the band.
    reclaim: z.boolean().default(false),
    breakDate: z.string().nullable().default(null),
    reclaimDate: z.string().nullable().default(null),
    reclaimTradingDaysAgo: num.default(null),
  }),
  nineTurn: z.object({
    buyCount: z.number().default(0),
    sellCount: z.number().default(0),
    last9Type: z.enum(["低9", "高9"]).nullable().default(null),
    last9Date: z.string().nullable().default(null),
    last9TradingDaysAgo: num.default(null),
  }),
  volume: z.object({
    volRatio: num.default(null),
    vol5dVsPrev5dPct: num.default(null),
  }),
  // 换手率 (ta.py 口径）: float shares ≈ float_market_cap / last_price
  // from the auction snapshot, each day's turnover = volume / float
  // shares. todayPct vs the 60-day mean (today included) and their
  // ratio. error set when the auction call was attempted and failed
  // (so the cache-freshness check does not refetch on every open);
  // both null on rows cached before this field existed, which refetch
  // once in the background. ETFs: not applicable, error explains.
  turnoverRate: z
    .object({
      todayPct: num.default(null),
      avg60Pct: num.default(null),
      ratio: num.default(null),
      error: z.string().nullable().default(null),
    })
    .default({ todayPct: null, avg60Pct: null, ratio: null, error: null }),
  // OBV 能量潮 (ta.py 口径）: cumulative signed volume, trend = today
  // vs 10 trading days ago. 20-stock backtest: 稳健买点 + OBV 上升 win
  // 69% / 20d +5.83% (n=42) vs 62% base, but the 2026-12-15 holdings
  // retest (9 A-share holdings, ~5 years) showed no gain from adding
  // OBV/ATR (win 57% with vs 64% without) — reference only. Null on rows cached before this field existed
  // (getStockDetail refetches those once in the background).
  obv: z
    .object({
      trend10d: z.enum(["上升", "下降"]).nullable().default(null),
    })
    .default({ trend10d: null }),
  // ATR(14) (ta.py 口径）: mean true range of the last 14 bars vs the
  // 14 bars ending 14 days ago. 20-stock backtest: 收缩 win 66% /
  // +3.56%, 放大 only 59%; holdings retest showed no gain (57% with
  // OBV/ATR vs 64% without) — reference only. prevValue is the comparison window's
  // ATR, shown so the 收缩/放大 read carries its numbers.
  atr: z
    .object({
      value: num.default(null),
      prevValue: num.default(null),
      vsPrev14: z.enum(["收缩", "放大"]).nullable().default(null),
    })
    .default({ value: null, prevValue: null, vsPrev14: null }),
  notices: z.object({
    error: z.string().nullable().default(null),
    // False for ETFs: 个股公告筛选不适用.
    applicable: z.boolean().default(true),
    items: z
      .array(
        z.object({
          title: z.string().max(300),
          date: z.string().nullable().default(null),
        }),
      )
      .max(20)
      .default([]),
  }),
});
type Technical = z.infer<typeof technicalPayload>;

// Conservative recommendation graded server-side from the technical
// payload + valuation tier + sector board, with every basis item
// spelled out (current value, judgment, backtest evidence). Only when
// all five conditions hold — 下轨收回确认 + 低于 MA60 超 10% + MACD 柱
// 转强 + 近 5 日公告无重大利空 + 估值低估/合理 — is the grade
// 可分批关注； 高9 / 零轴上死叉 override to 谨慎/减仓警示. Signals are
// deliberately rare （宁缺毋滥）; this is information, not advice.
const recommendationPayload = z.object({
  grade: z.enum(["可分批关注", "等待确认", "观望", "谨慎/减仓警示"]),
  summary: z.string(),
  satisfiedCount: z.number(),
  totalConditions: z.number(),
  // Conditions still missing, each with its trigger price/level.
  missing: z.array(z.string()),
  basis: z.array(
    z.object({
      label: z.string(),
      status: z.enum(["满足", "未满足", "警示", "参考", "未知"]),
      value: z.string(),
      detail: z.string(),
    }),
  ),
  notices: z.array(
    z.object({
      title: z.string(),
      date: z.string().nullable(),
      flagged: z.boolean(),
    }),
  ),
  backtestNote: z.string(),
  disclaimer: z.string(),
  asOf: z.string().nullable(),
});
type Recommendation = z.infer<typeof recommendationPayload>;

const detailPayload = z.object({
  thscode: z.string(),
  ticker: z.string(),
  name: z.string(),
  exchange: z.string().nullable(),
  assetType: z.string().default("a-share"),
  technical: technicalPayload.nullable().default(null),
  snapshot: z.object({
    error: z.string().nullable(),
    timestamp: num,
    item: z
      .object({
        lastPrice: num,
        priceChange: num,
        priceChangeRatioPct: num,
        openPrice: num,
        highPrice: num,
        lowPrice: num,
        prevPrice: num,
        volume: num,
        turnover: num,
      })
      .nullable(),
  }),
  history: z.object({
    error: z.string().nullable(),
    timestamp: num,
    bars: z.array(
      z.object({
        dateMs: z.number(),
        open: num,
        high: num,
        low: num,
        close: num,
        volume: num,
        turnover: num,
      }),
    ),
  }),
  valuation: z.object({
    error: z.string().nullable(),
    timestamp: num,
    item: z
      .object({
        peTtm: num,
        peMrq: num,
        pbMrq: num,
        psTtm: num,
        pcfTtm: num,
      })
      .nullable(),
  }),
  financial: z.object({
    error: z.string().nullable(),
    report: z.string().nullable(),
    abilities: z.array(
      z.object({
        ability: z.string(),
        indicators: z.array(
          z.object({ indexId: z.string(), value: z.string().nullable() }),
        ),
      }),
    ),
  }),
});

const detailResponse = detailPayload.extend({
  fetchedAt: z.string(),
  fromCache: z.boolean(),
  // Graded on read (not stored) so it always reflects the latest cached
  // analysis tier and sector board; null while the technical payload
  // has not landed yet.
  recommendation: recommendationPayload.nullable().default(null),
});
type Detail = z.infer<typeof detailResponse>;

const homeStock = z.object({
  thscode: z.string(),
  ticker: z.string(),
  name: z.string(),
  exchange: z.string().nullable(),
  isFavorite: z.boolean(),
  isHolding: z.boolean(),
  assetType: z.string(),
  lastViewedAt: z.string().nullable(),
  favLastPrice: num,
  favChangePct: num,
  favUpdatedAt: z.string().nullable(),
  groupIds: z.array(z.number()),
  // Valuation tier badge shown next to the name in the holdings /
  // watchlist lists: the cached Muse analysis tier when one exists,
  // otherwise a preliminary tier from the batch valuation snapshot
  // (null until that snapshot lands; the list renders without waiting).
  // ETFs are 不适用.
  valuationTier: z
    .enum(["低估", "合理", "偏高", "高估", "不适用"])
    .nullable(),
  valuationTierSource: z.enum(["analysis", "preliminary"]).nullable(),
});

const watchlistGroupOut = z.object({
  id: z.number(),
  name: z.string(),
  stocks: z.array(homeStock),
  latestBriefing: z
    .object({
      id: z.number(),
      title: z.string(),
      summary: z.string(),
      body: z.string(),
      generatedAt: z.string(),
    })
    .nullable(),
});

const jobStatus = z.enum(["pending", "done", "failed"]);

// Structured company profile added 2026-12-14: fair-value range, sector +
// peer comparison, shareholder count, main-business revenue mix. Every
// field defaults so a partial agent payload still parses; a block the
// agent could not source carries unavailableReason instead of invented
// numbers. Null on analyses cached before this existed (getAnalysis
// regenerates those).
const profilePayload = z.object({
  fairValue: z
    .object({
      peLow: num.default(null),
      peHigh: num.default(null),
      pbLow: num.default(null),
      pbHigh: num.default(null),
      priceLow: num.default(null),
      priceHigh: num.default(null),
      currentPrice: num.default(null),
      position: z.string().max(300).default(""),
      basis: z.string().max(1200).default(""),
      unavailableReason: z.string().max(400).default(""),
    })
    .nullable()
    .default(null),
  sector: z
    .object({
      industry: z.string().max(160).default(""),
      concepts: z.array(z.string().max(60)).max(16).default([]),
      sectorName: z.string().max(160).default(""),
      sectorPeMedian: num.default(null),
      sectorPbMedian: num.default(null),
      sectorSampleSize: num.default(null),
      comparison: z.string().max(1200).default(""),
      peers: z
        .array(
          z.object({
            name: z.string().max(60),
            thscode: z.string().max(16).nullable().default(null),
            peTtm: num.default(null),
            pbMrq: num.default(null),
          }),
        )
        .max(10)
        .default([]),
      source: z.string().max(400).default(""),
      asOf: z.string().max(120).default(""),
      unavailableReason: z.string().max(400).default(""),
    })
    .nullable()
    .default(null),
  shareholders: z
    .object({
      count: num.default(null),
      prevCount: num.default(null),
      changePct: num.default(null),
      period: z.string().max(120).default(""),
      trend: z
        .array(
          z.object({
            period: z.string().max(60),
            count: z.number(),
          }),
        )
        .max(10)
        .default([]),
      interpretation: z.string().max(800).default(""),
      source: z.string().max(400).default(""),
      asOf: z.string().max(120).default(""),
      unavailableReason: z.string().max(400).default(""),
    })
    .nullable()
    .default(null),
  mainBusiness: z
    .object({
      summary: z.string().max(1000).default(""),
      revenueMix: z
        .array(
          z.object({
            name: z.string().max(80),
            sharePct: num.default(null),
            revenueText: z.string().max(80).default(""),
          }),
        )
        .max(10)
        .default([]),
      period: z.string().max(120).default(""),
      source: z.string().max(400).default(""),
      asOf: z.string().max(120).default(""),
      unavailableReason: z.string().max(400).default(""),
    })
    .nullable()
    .default(null),
});

// Structured six-module research (china_stock_research framework, v3
// concise edition). Each module: 1-2 key facts (key figures keep just
// their date) plus a one-line interpretation; openQuestions stays in
// the schema for cached v2 rows but is always saved empty and never
// rendered. Null on analyses cached before the framework upgrade
// (getAnalysis regenerates those). ETFs carry an empty modules list
// with companyType explaining the framework does not apply.
const researchPayload = z.object({
  // Company-type judgment, e.g. 「消费品牌（白酒）」/「项目订单型（基建）」.
  companyType: z.string().max(200).default(""),
  // Overlay chosen for that type and why, one line.
  overlay: z.string().max(300).default(""),
  modules: z
    .array(
      z.object({
        key: z.enum([
          "strategy",
          "business",
          "financial",
          "moat",
          "risk",
          "valuation",
        ]),
        title: z.string().max(40),
        facts: z.array(z.string().max(500)).max(6).default([]),
        interpretation: z.string().max(1200).default(""),
        openQuestions: z.array(z.string().max(400)).max(5).default([]),
      }),
    )
    .max(6)
    .default([]),
});

const analysisPayload = z.object({
  thscode: z.string(),
  verdict: z.string().min(1).max(200),
  // Current structure (user preference 2026-12-14): 大新闻 / 估值合理性 / 风险分析,
  // trend compressed to a line or two of background.
  bigNews: z.string().max(3000).default(""),
  valuation: z.string().min(1).max(3000),
  // Structured valuation tier, shown as the badge in the detail page's
  // 估值 section; must match the tier stated in `valuation`. Null on
  // analyses cached before this field existed (client parses the text).
  valuationTier: z
    .enum(["低估", "合理", "偏高", "高估", "不适用"])
    .nullable()
    .default(null),
  // One or two sentences backing the tier, shown next to the badge.
  valuationBasis: z.string().max(400).default(""),
  // Methodology version the tier/range were derived under; analyses
  // cached before versioning parse as v1 and regenerate on open.
  valuationStandard: z.number().int().min(1).max(99).default(1),
  // Framework version (see ANALYSIS_FRAMEWORK_VERSION); pre-framework
  // cached rows parse as v1 and regenerate on open.
  frameworkVersion: z.number().int().min(1).max(99).default(1),
  research: researchPayload.nullable().default(null),
  riskAnalysis: z.string().max(3000).default(""),
  // False only when there is no material risk worth flagging; the client
  // highlights the risk section red only when this is true. Defaults true
  // so cached analyses (which always listed risks) stay highlighted.
  hasRisk: z.boolean().default(true),
  trendBrief: z.string().max(600).default(""),
  profile: profilePayload.nullable().default(null),
  risks: z.array(z.string().max(300)).max(8),
  dataTime: z.string().nullable(),
  // Legacy fields from the first structure, kept optional so cached rows parse.
  trend: z.string().max(2000).default(""),
  financial: z.string().max(2000).default(""),
  capitalNews: z.string().max(2000).default(""),
  conclusion: z.string().max(2000).default(""),
});

const briefingOut = z.object({
  id: z.number(),
  title: z.string(),
  summary: z.string(),
  body: z.string(),
  source: z.string(),
  generatedAt: z.string(),
});

// Sector board below the pre-market briefing: A股热门板块涨跌 （同花顺
// 概念/行业指数日线） + 美股板块涨跌 (Yahoo Finance 主题/板块 ETF 代理，
// 同花顺公开 API 无美股板块接口）. During a market's session its group
// is today's intraday move (mode "intraday", labeled 盘中·今日）; outside
// the session it is the last completed close （上一交易日 / 隔夜）. Each
// group carries its own mode, trade date, source label and error so a
// partial failure renders honestly instead of blanking the module.
const sectorItem = z.object({
  name: z.string().max(40),
  icon: z.string().max(8),
  // 同花顺指数代码 (885728.TI) or US ETF ticker (AIQ).
  code: z.string().max(16),
  // The actual index / ETF behind the display name, shown on the tile.
  indexName: z.string().max(80),
  changePct: num,
});
const sectorGroup = z.object({
  // "intraday" = today's session still running, changePct is vs the
  // previous close as of the fetch; "close" = last completed session.
  // Defaulted so snapshots cached before this field existed still parse.
  mode: z.enum(["intraday", "close"]).default("close"),
  tradeDate: z.string().max(20).nullable(),
  source: z.string().max(200),
  error: z.string().max(500).nullable(),
  items: z.array(sectorItem).max(40),
  // Per-group fetch stamps (ISO), stamped by saveSectorBoards: groups
  // are fetched independently now, so the board-level fetchedAt cannot
  // speak for a group kept from cache. fetchedAt = when this group's
  // data was fetched; attemptedAt = last fetch attempt for this group
  // (a failed attempt keeps the old data but still stamps attemptedAt,
  // which drives the anti-loop retry windows without falsely proving
  // a holiday). Null on snapshots cached before these fields existed;
  // freshness then falls back to the board-level fetchedAt.
  fetchedAt: z.string().nullable().default(null),
  attemptedAt: z.string().nullable().default(null),
});
const sectorBoardPayload = z.object({
  aShare: sectorGroup,
  us: sectorGroup,
});

// ---- valuation tier for list badges ----
// Same judgment as the detail page: a cached Muse analysis tier wins;
// without one, a preliminary tier from PE/PB (+ profit growth when a
// detail fetch has seen it). The preliminary formula mirrors the
// client's preliminaryJudgment exactly (calibrated A-share PEG bands,
// growth capped at 40%, PE absolute bands as fallback) so list and
// detail never disagree on the preliminary read.

type ValuationTier = "低估" | "合理" | "偏高" | "高估" | "不适用";
const TIER_ORDER: ValuationTier[] = ["低估", "合理", "偏高", "高估"];

// Analyses cached before the structured tier field used 便宜/偏贵/过贵.
function tierFromText(text: string): ValuationTier | null {
  const match = text.match(/低估|便宜|(?<!不)合理|偏高|偏贵|高估|过贵|不适用/);
  if (!match) return null;
  const word = match[0];
  if (word === "便宜") return "低估";
  if (word === "偏贵") return "偏高";
  if (word === "过贵") return "高估";
  return word as ValuationTier;
}

function preliminaryTier(
  peTtm: number | null,
  peMrq: number | null,
  pbMrq: number | null,
  profitGrowth: number | null,
): ValuationTier | null {
  const pe = peTtm ?? peMrq;
  if (pe === null || pe <= 0) return null;
  let idx: number;
  if (profitGrowth !== null && profitGrowth >= 5) {
    const peg = pe / Math.min(profitGrowth, 40);
    idx = peg < 1 ? 0 : peg <= 1.8 ? 1 : peg <= 2.8 ? 2 : 3;
  } else {
    idx = pe < 15 ? 0 : pe < 30 ? 1 : pe < 50 ? 2 : 3;
  }
  if (pbMrq !== null && pbMrq >= 12 && idx < 2) idx = 2;
  if (pbMrq !== null && pbMrq <= 1.2 && pe <= 15) idx = 0;
  return TIER_ORDER[idx] ?? null;
}

function listTier(
  row: typeof schema.stocks.$inferSelect,
  analysisTier: ValuationTier | null,
): {
  valuationTier: ValuationTier | null;
  valuationTierSource: "analysis" | "preliminary" | null;
} {
  if (analysisTier) {
    return { valuationTier: analysisTier, valuationTierSource: "analysis" };
  }
  if (row.assetType === "fund-etf") {
    return { valuationTier: "不适用", valuationTierSource: null };
  }
  const tier = preliminaryTier(
    row.valPeTtm,
    row.valPeMrq,
    row.valPbMrq,
    row.valProfitGrowth,
  );
  return {
    valuationTier: tier,
    valuationTierSource: tier ? "preliminary" : null,
  };
}

// Cached Muse analysis tier per stock, for the list valuation badge
// (getHome seeds it, getListPrices is the authoritative refresh path).
async function analysisTierByCode(
  ctx: Ctx,
): Promise<Map<string, ValuationTier>> {
  const db = ctx.db<typeof schema>();
  const rows = await db
    .select({
      thscode: schema.analyses.thscode,
      payload: schema.analyses.payload,
    })
    .from(schema.analyses);
  const byCode = new Map<string, ValuationTier>();
  for (const a of rows) {
    const parsed = analysisPayload.safeParse(JSON.parse(a.payload));
    if (!parsed.success) continue;
    const tier =
      parsed.data.valuationTier ??
      tierFromText(parsed.data.valuation) ??
      tierFromText(parsed.data.verdict);
    if (tier) byCode.set(a.thscode, tier);
  }
  return byCode;
}

// ---- 稳健推荐与依据 grading ----
// Backtest calibration (technical_analysis skill, 2026-12-15; 20 stocks,
// ~5 years): confirmation entry （跌破布林下轨后 5 日内收回轨内） 20-day
// win 52% / +1.57%; adding 低于 MA60 超 10% lifts it to 60% / +3.01%;
// adding MACD 柱转强 to 61% / +3.31%. 高9后 5 日平均 -0.92% （高9+上轨
// -1.02%); 零轴上死叉后多数下跌 （胜率仅 38-41%); 多头排列中金叉追高
// 20 日 -2.38% / 胜 33%，必须回避. Volume-ratio and RSI filters tested
// useless or harmful, so 量价 is shown as reference only, never a
// grading condition. Two later candidate indicators (2026-12-15,
// user asked for indicators they had not considered; KDJ 低位金叉 and
// RSI<35 tested with no gain and were not adopted): on the 20-stock
// sample OBV 近 10 日上升 lifted the 稳健买点 to win 69% / 20d +5.83%
// (n=42, from 62%) and ATR 收缩 won 66% / +3.56% （放大 only 59%).
// But the 2026-12-15 retest on the user's 9 A-share holdings over
// ~5 years did not validate that gain: win 57% with OBV/ATR overlaid
// vs 64% without. So both are reference-only display in the basis,
// never part of the five grading conditions. The grade is
// deliberately stingy: partial setups
// are 等待确认/观望 with the missing conditions and trigger prices
// spelled out, never rounded up to a recommendation.
const BACKTEST_NOTE =
  "回测依据（20 只股票近 5 年，technical_analysis 校准）：跌破布林下轨后收回轨内确认入场，20 日胜率 52%、平均 +1.57%；叠加低于 MA60 超 10% 后胜率 60%、+3.01%；再叠加 MACD 柱转强胜率 61%、+3.31%。参考指标 OBV/ATR（不参与分级）：20 只股票样本中，稳健买点叠加 OBV 近 10 日上升胜率 69%、20 日 +5.83%（样本 42 个），ATR 收缩胜率 66%、+3.56%，放大仅 59%；但 2026-12-15 用 9 只 A 股持仓近 5 年复测，叠加 OBV/ATR 时胜率 57%、不叠加 64%，增益未在持仓样本验证出来，所以只作参考展示、不参与分级。KDJ 低位金叉、RSI<35 回测无增益，未采用。高9 后 5 日平均 -0.92%；多头排列中金叉追高 20 日 -2.38%、胜率仅 33%，须回避。胜率不是保证，样本期以震荡市为主。";
const RECOMMENDATION_DISCLAIMER =
  "稳健分级宁缺毋滥：五项条件全满足才给「可分批关注」，信号稀少是正常的，多数时间应是等待或观望。技术面只管择时，消息面定性、估值定贵贱；盘中最后一根 K 线未收盘，收盘后信号可能变化。仅供参考，不构成投资建议。";

// Major-negative notice screen for the last 5 calendar days. Keyword
// based and deliberately over-inclusive （减持/质押/亏损类标题一律先拦）:
// a false block only delays a signal, a missed 利空 breaks the whole
// premise. Titles are shown verbatim so the user can judge.
const NOTICE_RISK_KEYWORDS = [
  "立案",
  "调查",
  "处罚",
  "警示函",
  "监管函",
  "退市",
  "停牌",
  "预亏",
  "亏损",
  "业绩预减",
  "净利润下降",
  "大幅下降",
  "下滑",
  "减持",
  "质押",
  "冻结",
  "诉讼",
  "仲裁",
  "违约",
  "逾期",
  "商誉减值",
  "计提减值",
  "资产减值",
  "风险提示",
  "终止上市",
];

function fmt2(value: number | null): string {
  return value === null ? "--" : value.toFixed(2);
}
function fmt3(value: number | null): string {
  return value === null ? "--" : value.toFixed(3);
}
function fmtSignedPct(value: number | null): string {
  if (value === null) return "--";
  return `${value >= 0 ? "+" : ""}${value.toFixed(2)}%`;
}

type SectorBoardData = z.infer<typeof sectorBoardPayload>;

interface RecommendationContext {
  tier: ValuationTier | null;
  tierSource: "analysis" | "preliminary" | null;
  tierBasis: string;
  // Concepts/industry from the cached analysis profile, for matching a
  // tile on the hot-sector board; empty before an analysis exists.
  sectorNames: string[];
  board: (SectorBoardData & { fetchedAt: string }) | null;
}

function sectorBasis(ctx: RecommendationContext): {
  value: string;
  detail: string;
} {
  const board = ctx.board;
  if (!board || board.aShare.items.length === 0) {
    return {
      value: "板块数据暂缺",
      detail:
        "热门板块涨跌尚未取到（主页板块模块刷新后这里会带上）；板块强弱只作背景参考，不参与分级条件。",
    };
  }
  const items = board.aShare.items.filter((i) => i.changePct !== null);
  const dateNote = board.aShare.tradeDate
    ? `A股热门板块${board.aShare.mode === "intraday" ? "盘中·今日" : ""} ${board.aShare.tradeDate} 涨跌`
    : "A股热门板块上一交易日涨跌";
  const strip = (s: string) =>
    s.replace(/（行业）|\(.*?\)|概念|行业|板块/g, "").trim();
  const matched = items.find((item) =>
    ctx.sectorNames.some((name) => {
      const a = strip(name);
      const b = strip(item.indexName);
      const c = strip(item.name);
      return (
        a.length >= 2 &&
        (a.includes(b) || b.includes(a) || a.includes(c) || c.includes(a))
      );
    }),
  );
  if (matched) {
    return {
      value: `${matched.name}（${matched.indexName}）${fmtSignedPct(matched.changePct)}`,
      detail: `${dateNote}，与本股所属概念/行业匹配。板块强弱只作背景：板块大跌时超卖信号要更谨慎，板块转强也不能替代个股五项条件。`,
    };
  }
  const sorted = [...items].sort(
    (a, b) => (b.changePct ?? 0) - (a.changePct ?? 0),
  );
  const leader = sorted[0];
  const laggard = sorted[sorted.length - 1];
  const context =
    leader && laggard
      ? `领涨 ${leader.name} ${fmtSignedPct(leader.changePct)}，领跌 ${laggard.name} ${fmtSignedPct(laggard.changePct)}`
      : "暂无涨跌数据";
  return {
    value: context,
    detail:
      ctx.sectorNames.length > 0
        ? `${dateNote}；本股所属行业/概念（${ctx.sectorNames.slice(0, 3).join("、")}）不在热门板块名单内，未硬凑匹配，只列市场领涨领跌作背景，不参与分级。`
        : `${dateNote}；尚未生成 Muse 分析、未匹配到所属板块，只列市场领涨领跌作背景，不参与分级。`,
  };
}

// 换手率 basis item (technical_analysis 口径）: absolute bands
// <1% 低迷 / 1-3% 正常 / 3-7% 活跃 / >7% 高换手 / >15% 极端， but the
// ratio vs the stock's own 60-day mean is the primary read （大盘股
// 标准下移、小盘股上移）. Interpretation is position-aware: low
// position + expanding turnover = funds entering; high position +
// surging turnover = distribution warning; ratio <0.5 = 地量磨底.
// Reference only, never a grading condition: turnover confirms the
// volume read in the same direction, it is not a buy/sell signal on
// its own （回测：跌破下轨 + 地量 -0.85%，地量只配低9).
function turnoverBasis(
  t: Technical,
  isEtf: boolean,
): Recommendation["basis"][number] {
  const tr = t.turnoverRate;
  const label = "换手率（仅参考，不作条件）";
  if (isEtf) {
    return {
      label,
      status: "参考",
      value: "ETF 不适用个股换手率口径",
      detail:
        "ETF 看跟踪指数成交与场内溢价，流通股本换手口径不适用，不参与分级。",
    };
  }
  if (tr.todayPct === null) {
    return {
      label,
      status: "未知",
      value: "换手率暂缺",
      detail: `流通市值快照未取到${tr.error ? `（${tr.error}）` : ""}，换手率无法计算；点上方「刷新」重试。缺失不影响五项分级条件。`,
    };
  }
  const today = tr.todayPct;
  const band =
    today > 15
      ? "极端"
      : today > 7
        ? "高换手"
        : today >= 3
          ? "活跃"
          : today >= 1
            ? "正常"
            : "低迷";
  const ratio = tr.ratio;
  const ratioText =
    ratio === null ? "相对倍数暂缺" : `为 60 日均值的 ${ratio.toFixed(2)} 倍`;
  const value = `今日换手 ${today.toFixed(2)}%（${band}）· 60 日均 ${tr.avg60Pct === null ? "--" : `${tr.avg60Pct.toFixed(2)}%`} · ${ratioText}`;
  const lowPosition =
    (t.deviationMa60Pct !== null && t.deviationMa60Pct < -10) ||
    (t.dist60dHighPct !== null && t.dist60dHighPct < -20) ||
    (t.bollinger.pctB !== null && t.bollinger.pctB <= 20);
  const highPosition =
    (t.bollinger.pctB !== null && t.bollinger.pctB >= 80) ||
    (t.dist60dHighPct !== null && t.dist60dHighPct >= -5);
  const surging = (ratio !== null && ratio >= 1.5) || today > 7;
  const shrinking = ratio !== null && ratio < 0.5;
  const caveat =
    "绝对分档只作粗参考（大盘股标准下移、小盘股上移），优先看相对自身 60 日均值的倍数；流通股本按流通市值/现价估算，盘中今日换手尚未走完、会低估全天。换手与量比同向验证，不单独作买卖信号、不参与五项分级。";
  if (highPosition && surging) {
    return {
      label,
      status: "警示",
      value,
      detail: `高位换手骤增：股价贴布林上轨/近 60 日高点时筹码交换明显放大，警惕派发与获利了结，高位放量滞涨尤其要防回调，不追高。${caveat}`,
    };
  }
  if (lowPosition && surging) {
    return {
      label,
      status: "参考",
      value,
      detail: `低位换手放大：股价深偏离 MA60/距高点较远时换手明显高于常态，有资金进场迹象；与布林下轨收回确认同向时可信度更高，但仍须等五项条件齐备。${caveat}`,
    };
  }
  if (highPosition && shrinking) {
    return {
      label,
      status: "参考",
      value,
      detail: `高位缩量：股价在高位但换手萎缩到 60 日均值一半以下，上攻动能衰减、追高意愿不足，防冲高回落；缩量也可能是获利盘惜售，结合布林 %B 与 MACD 柱方向看，不单独下结论。${caveat}`,
    };
  }
  if (shrinking) {
    return {
      label,
      status: "参考",
      value,
      detail: `地量低换手：换手萎缩到 60 日均值一半以下，抛压衰竭、常在磨底阶段；但回测显示跌破下轨 + 地量无效（-0.85%），地量只配低9，不能单独当买点。${caveat}`,
    };
  }
  if (today > 7) {
    return {
      label,
      status: "参考",
      value,
      detail: `今日${band}：筹码交换剧烈、多空分歧大，短线波动会放大；位置不算极端时先看量价与布林位置定方向，不凭换手本身下结论。${caveat}`,
    };
  }
  return {
    label,
    status: "参考",
    value,
    detail: `换手${band}、相对自身常态无明显异动，没有异常资金进出信号。${caveat}`,
  };
}

// OBV / ATR reference items (ta.py 口径）: positive overlays on the
// 20-stock sample, but the 2026-12-15 holdings retest (9 A-share
// holdings, ~5 years; win 57% with OBV/ATR vs 64% without) did not
// validate the gain, so both are shown for reference only — neither
// may veto or substitute for the five grading conditions.
function obvBasis(t: Technical): Recommendation["basis"][number] {
  const label = "OBV 能量潮（仅参考，不作条件）";
  const trend = t.obv.trend10d;
  if (trend === null) {
    return {
      label,
      status: "未知",
      value: "OBV 暂缺",
      detail:
        "旧缓存尚无 OBV 数据，后台刷新补齐后显示（或点上方「刷新」）。缺失不影响五项分级条件。",
    };
  }
  if (trend === "上升") {
    return {
      label,
      status: "参考",
      value: "近 10 日上升",
      detail:
        "价格还没明显动、量先动，有资金悄悄进场的迹象。20 只股票样本回测：稳健买点叠加 OBV 近 10 日上升，胜率 62%→69%、20 日平均 +5.83%（样本 42 个）；但 2026-12-15 用 9 只 A 股持仓近 5 年复测，叠加 OBV/ATR 时胜率 57%、不叠加 64%，增益未在持仓样本验证出来，所以只作参考展示、不参与分级，也不能替代五项条件。",
    };
  }
  return {
    label,
    status: "参考",
    value: "近 10 日下降",
    detail:
      "量能方向与买点不一致，没有资金悄悄进场的迹象。20 只股票样本回测中 OBV 上升叠加稳健买点胜率 69%、+5.83%（样本 42 个）；但 2026-12-15 用 9 只 A 股持仓近 5 年复测，叠加 OBV/ATR 时胜率 57%、不叠加 64%，增益未在持仓样本验证出来，所以只作参考展示、不参与分级，下降也不否决五项条件本身。",
  };
}

function atrBasis(t: Technical): Recommendation["basis"][number] {
  const label = "ATR 波动（仅参考，不作条件）";
  const { value, prevValue, vsPrev14 } = t.atr;
  if (value === null || vsPrev14 === null) {
    return {
      label,
      status: "未知",
      value: "ATR 暂缺",
      detail:
        "旧缓存尚无 ATR 数据，后台刷新补齐后显示（或点上方「刷新」）。缺失不影响五项分级条件。",
    };
  }
  const numbers = `ATR(14) ${value.toFixed(3)} 元（前 14 日 ${prevValue === null ? "--" : prevValue.toFixed(3)} 元）`;
  if (vsPrev14 === "收缩") {
    return {
      label,
      status: "参考",
      value: `${numbers} · 收缩`,
      detail:
        "波动收敛说明抛压枯竭、筹码趋于稳定。20 只股票样本回测：稳健买点叠加 ATR 收缩胜率 66%、20 日 +3.56%；但 2026-12-15 用 9 只 A 股持仓近 5 年复测，叠加 OBV/ATR 时胜率 57%、不叠加 64%，增益未在持仓样本验证出来，所以只作参考展示、不参与分级，收缩本身不构成买点。",
    };
  }
  return {
    label,
    status: "参考",
    value: `${numbers} · 放大`,
    detail:
      "波动放大说明多空分歧仍大、抛压未枯竭。20 只股票样本回测：ATR 放大时稳健买点胜率仅 59%（收缩为 66%、+3.56%）；但 2026-12-15 用 9 只 A 股持仓近 5 年复测，叠加 OBV/ATR 时胜率 57%、不叠加 64%，增益未在持仓样本验证出来，所以只作参考展示、不参与分级，放大也不否决五项条件本身；仓位上更宜分批、留余地。",
  };
}

function computeRecommendation(
  technical: Technical | null,
  assetType: string,
  ctx: RecommendationContext,
): Recommendation | null {
  if (!technical) return null;
  const isEtf = assetType === "fund-etf";
  if (technical.error || technical.close === null) {
    return {
      grade: "观望",
      summary: `技术指标计算失败：${technical.error ?? "日K数据不足"}。没有真实指标就不给推荐，点上方「刷新」重试。`,
      satisfiedCount: 0,
      totalConditions: 5,
      missing: ["技术指标未取到，先刷新数据再看分级"],
      basis: [],
      notices: [],
      backtestNote: BACKTEST_NOTE,
      disclaimer: RECOMMENDATION_DISCLAIMER,
      asOf: technical.date,
    };
  }
  const t = technical;
  const close = t.close;
  const bb = t.bollinger;
  const macd = t.macd;
  const nine = t.nineTurn;

  // Notices in the last 5 calendar days (Asia/Shanghai dates).
  const todayKey = cstDateKey(new Date());
  const cutoff = new Date(`${todayKey}T00:00:00+08:00`);
  cutoff.setDate(cutoff.getDate() - 4);
  const cutoffKey = cstDateKey(cutoff);
  const recentNotices = t.notices.items
    .filter((n) => n.date !== null && n.date >= cutoffKey && n.date <= todayKey)
    .map((n) => ({
      title: n.title,
      date: n.date,
      flagged: NOTICE_RISK_KEYWORDS.some((k) => n.title.includes(k)),
    }));
  const flaggedNotices = recentNotices.filter((n) => n.flagged);

  // The five conservative conditions.
  const cReclaim = bb.reclaim;
  const cDeep =
    t.deviationMa60Pct !== null && t.deviationMa60Pct < -10;
  const cMacd =
    macd.hist !== null && macd.histPrev !== null && macd.hist > macd.histPrev;
  const cNotices =
    t.notices.applicable && !t.notices.error && flaggedNotices.length === 0;
  const cTier = ctx.tier === "低估" || ctx.tier === "合理";
  const conditions = [cReclaim, cDeep, cMacd, cNotices, cTier];
  const satisfied = conditions.filter(Boolean).length;

  // Warnings override any buy setup.
  const warnNine =
    nine.last9Type === "高9" &&
    nine.last9TradingDaysAgo !== null &&
    nine.last9TradingDaysAgo <= 5;
  const warnCross =
    macd.lastCrossType === "死叉" &&
    macd.lastCrossTradingDaysAgo !== null &&
    macd.lastCrossTradingDaysAgo <= 5 &&
    macd.lastCrossDif !== null &&
    macd.lastCrossDif > 0;
  const atUpperBand = bb.pctB !== null && bb.pctB >= 80;

  const deepTrigger =
    t.ma60 !== null ? t.ma60 * 0.9 : null;
  const missing: string[] = [];
  if (!cReclaim) {
    missing.push(
      bb.belowLower
        ? `等收盘收回布林下轨 ${fmt2(bb.lower)} 元上方确认（当前收盘 ${fmt2(close)} 元仍在轨下，跌破后 5 个交易日内收回才算确认，下轨每日变动）`
        : `尚未出现确认信号：需先跌破布林下轨（当前 ${fmt2(bb.lower)} 元）、再在 5 个交易日内收盘收回轨内`,
    );
  }
  if (!cDeep) {
    missing.push(
      `股价需低于 MA60 超 10%，即约 ${fmt2(deepTrigger)} 元以下（MA60 ${fmt2(t.ma60)} 元，当前偏离 ${fmtSignedPct(t.deviationMa60Pct)}）`,
    );
  }
  if (!cMacd) {
    missing.push(
      `等 MACD 柱转强（今日柱 ${fmt3(macd.hist)}，前日 ${fmt3(macd.histPrev)}，尚未转强）`,
    );
  }
  if (!cNotices) {
    if (!t.notices.applicable) {
      missing.push("ETF 不适用个股公告筛选，稳健分级不给「可分批关注」");
    } else if (t.notices.error) {
      missing.push(`近 5 日公告获取失败（${t.notices.error}），消息面未核实前不给分批关注`);
    } else {
      missing.push(
        `近 5 日公告有需警惕事项，先核实再考虑：${flaggedNotices.map((n) => n.title).join("；")}`,
      );
    }
  }
  if (!cTier) {
    missing.push(
      isEtf
        ? "ETF 估值档位不适用，稳健分级不给「可分批关注」"
        : ctx.tier
          ? `估值档位为「${ctx.tier}」，不在低估/合理范围，先等估值回落或盈利兑现`
          : "估值档位暂无法判断（PE 为负或数据缺失），生成 Muse 分析核实后再看",
    );
  }

  let grade: Recommendation["grade"];
  if (warnNine || warnCross) {
    grade = "谨慎/减仓警示";
  } else if (satisfied === 5) {
    grade = "可分批关注";
  } else if (
    cReclaim ||
    bb.belowLower ||
    [cReclaim, cDeep, cMacd].filter(Boolean).length >= 2 ||
    (cDeep && bb.pctB !== null && bb.pctB <= 20)
  ) {
    grade = "等待确认";
  } else {
    grade = "观望";
  }

  const warnReasons: string[] = [];
  if (warnNine) {
    warnReasons.push(
      `神奇九转高9（${nine.last9Date ?? ""}）${atUpperBand ? "且贴布林上轨" : ""}`,
    );
  }
  if (warnCross) {
    warnReasons.push(`MACD 零轴上死叉（${macd.lastCrossDate ?? ""}）`);
  }
  // OBV/ATR ride along in the summary only when a setup is live or
  // forming, as reference readings; they never change the grade (the
  // 2026-12-15 holdings retest did not validate any gain from them).
  const referenceParts: string[] = [];
  if (t.obv.trend10d !== null) {
    referenceParts.push(
      t.obv.trend10d === "上升" ? "OBV 近 10 日上升" : "OBV 近 10 日下降",
    );
  }
  if (t.atr.vsPrev14 !== null) {
    referenceParts.push(
      t.atr.vsPrev14 === "收缩" ? "ATR 收缩" : "ATR 放大",
    );
  }
  const referenceText =
    referenceParts.length > 0
      ? `OBV/ATR 仅参考：${referenceParts.join("、")}（不参与分级）。`
      : "";
  const summary =
    grade === "谨慎/减仓警示"
      ? `出现${warnReasons.join(" + ")}警示，优先防回调、不追高；已有仓位按减仓警示对待，而不是加仓信号。五项买入条件满足 ${satisfied}/5。`
      : grade === "可分批关注"
        ? `五项稳健条件全部满足：下轨收回确认 + 低于 MA60 超 10% + MACD 柱转强 + 近 5 日公告无重大利空 + 估值低估/合理。${referenceText}信号稀少，分批而非一次买满；收盘再跌破布林下轨则确认失效，需重新评估。`
        : grade === "等待确认"
          ? `买点正在形成但条件未齐（满足 ${satisfied}/5），还差：${missing.join("；")}。${referenceText}条件未齐前不硬凑推荐。`
          : `稳健买点未形成（只满足 ${satisfied}/5），宁缺毋滥，继续观望。触发参考：${missing.join("；")}。`;

  const maArrangement =
    t.ma5 !== null && t.ma10 !== null && t.ma20 !== null && t.ma60 !== null
      ? t.ma5 > t.ma10 && t.ma10 > t.ma20 && t.ma20 > t.ma60
        ? "多头排列（MA5>10>20>60）"
        : t.ma5 < t.ma10 && t.ma10 < t.ma20 && t.ma20 < t.ma60
          ? "空头排列（MA5<10<20<60）"
          : "均线交织，无明确排列"
      : "均线数据不足";
  const chaseWarning =
    maArrangement.startsWith("多头") &&
    macd.lastCrossType === "金叉" &&
    macd.lastCrossTradingDaysAgo !== null &&
    macd.lastCrossTradingDaysAgo <= 5;
  const sector = sectorBasis(ctx);

  const basis: Recommendation["basis"] = [
    {
      label: "布林下轨确认（核心买点）",
      status: cReclaim ? "满足" : "未满足",
      value: `上轨 ${fmt2(bb.upper)} · 中轨 ${fmt2(bb.mid)} · 下轨 ${fmt2(bb.lower)} 元，%B ${bb.pctB === null ? "--" : bb.pctB.toFixed(1)}`,
      detail: cReclaim
        ? `${bb.breakDate ?? ""} 跌破下轨、${bb.reclaimDate ?? ""} 收盘收回轨内确认（${bb.reclaimTradingDaysAgo === 0 ? "今日确认" : `${bb.reclaimTradingDaysAgo} 个交易日前确认`}）。回测：确认入场 20 日胜率 52%、+1.57%，优于跌破当日接飞刀。`
        : bb.belowLower
          ? `收盘 ${fmt2(close)} 元仍在下轨下方，属接飞刀区：回测要求跌破后 5 个交易日内收回轨内才确认，未收回前不算买点。`
          : `未出现跌破下轨后收回的确认信号。回测：确认入场 20 日胜率 52%、+1.57%；没有确认就不硬凑。`,
    },
    {
      label: "深偏离 MA60（最强过滤）",
      status: cDeep ? "满足" : "未满足",
      value: `现价 ${fmt2(close)} 元，MA60 ${fmt2(t.ma60)} 元，偏离 ${fmtSignedPct(t.deviationMa60Pct)}`,
      detail: cDeep
        ? "低于 MA60 超 10%，满足深偏离过滤。回测：确认入场叠加深偏离胜率 60%、20 日 +3.01%。"
        : `未低于 MA60 超 10%（触发价约 ${fmt2(deepTrigger)} 元）。回测：叠加深偏离后胜率才从 52% 升到 60%，没到位置不提前下手。`,
    },
    {
      label: "MACD 动能",
      status: warnCross ? "警示" : cMacd ? "满足" : "未满足",
      value: `DIF ${fmt3(macd.dif)} · DEA ${fmt3(macd.dea)} · 柱 ${fmt3(macd.hist)}（前日 ${fmt3(macd.histPrev)}），零轴${macd.zeroAxis ?? "--"}${macd.lastCrossType ? `，最近${macd.lastCrossType} ${macd.lastCrossDate ?? ""}` : ""}`,
      detail: warnCross
        ? "零轴上死叉后多数下跌（回测胜率仅 38-41%），按减仓警示处理，压过任何超卖信号。"
        : cMacd
          ? "MACD 柱较前日转强。回测：确认入场 + 深偏离再叠加柱转强，胜率 61%、20 日 +3.31%。MACD 金叉本身约等于抛硬币，这里只用柱体方向做过滤。"
          : "MACD 柱尚未转强。回测：叠加柱转强后胜率 61%，未转强时宁可等一天确认。",
    },
    {
      label: "神奇九转",
      status: warnNine ? "警示" : "参考",
      value: `当前${nine.buyCount > 0 ? `低${nine.buyCount}` : nine.sellCount > 0 ? `高${nine.sellCount}` : "无计数"}${nine.last9Type ? `，最近完成 ${nine.last9Type}（${nine.last9Date ?? ""}）` : ""}`,
      detail: warnNine
        ? `高9 后 5 日平均 -0.92%${atUpperBand ? "，高9 贴上轨为 -1.02%" : ""}，短线防回调。`
        : nine.last9Type === "低9" &&
            nine.last9TradingDaysAgo !== null &&
            nine.last9TradingDaysAgo <= 5
          ? "近期出现低9，但回测显示低9 单独用无效，必须叠加下轨确认或深偏离，不单独作为买点。"
          : "九转只作参考：低9 单独无效、高9 是警示，计数未到 9 不构成信号。",
    },
    {
      label: "量价（仅参考，不作条件）",
      status: "参考",
      value: `量比 ${t.volume.volRatio === null ? "--" : t.volume.volRatio.toFixed(2)}（对前 5 日均量），近 5 日量能较前 5 日 ${fmtSignedPct(t.volume.vol5dVsPrev5dPct)}`,
      detail:
        "回测显示量比过滤无效甚至有害（跌破下轨 + 地量反而 -0.85%），所以量价只展示、不参与分级，避免过拟合。放量金叉在回测中是诱多（-1.75%），不是确认。",
    },
    turnoverBasis(t, isEtf),
    obvBasis(t),
    atrBasis(t),
    {
      label: "均线位置与 60 日高点",
      status: chaseWarning ? "警示" : "参考",
      value: `MA5 ${fmt2(t.ma5)} · MA10 ${fmt2(t.ma10)} · MA20 ${fmt2(t.ma20)} · MA60 ${fmt2(t.ma60)} · MA120 ${fmt2(t.ma120)} 元；距 60 日高点 ${fmtSignedPct(t.dist60dHighPct)}（高 ${fmt2(t.high60)} / 低 ${fmt2(t.low60)} 元）`,
      detail: chaseWarning
        ? `${maArrangement}且近期金叉：回测多头排列金叉追高 20 日 -2.38%、胜率 33%，须回避追高。`
        : `${maArrangement}。距 60 日高点跌幅越大、超卖信号在回测中越有效（跌超 20% 胜率 57%），但只作背景，深偏离以 MA60 为准。`,
    },
    {
      label: "消息面：近 5 日公告",
      status: !t.notices.applicable
        ? "参考"
        : t.notices.error
          ? "未知"
          : cNotices
            ? "满足"
            : "未满足",
      value: !t.notices.applicable
        ? "ETF 不适用个股公告筛选"
        : t.notices.error
          ? `公告获取失败：${t.notices.error}`
          : recentNotices.length === 0
            ? "近 5 日无新公告"
            : `近 5 日 ${recentNotices.length} 条公告${flaggedNotices.length > 0 ? `，其中 ${flaggedNotices.length} 条命中利空关键词` : "，未命中重大利空关键词"}`,
      detail: !t.notices.applicable
        ? "ETF 看跟踪指数与溢价，个股公告口径不适用，因此稳健分级不给分批关注。"
        : t.notices.error
          ? "消息面未核实前不给分批关注：技术超卖 + 重大利空时指标失效，必须先排除。"
          : flaggedNotices.length > 0
            ? "命中立案/处罚/减持/质押/亏损等关键词（宁可误拦）：技术信号再好也要先核实公告原文，确认不是重大利空再谈。"
            : "关键词筛选未发现立案、处罚、减持、质押、业绩变脸等重大利空标题；筛选可能漏检，重大事项仍以公告原文为准。",
    },
    {
      label: "板块强弱（背景）",
      status: "参考",
      value: sector.value,
      detail: sector.detail,
    },
    {
      label: "估值档位",
      status: isEtf ? "参考" : cTier ? "满足" : ctx.tier ? "未满足" : "未知",
      value: isEtf
        ? "ETF 不适用个股估值档位"
        : ctx.tier
          ? `${ctx.tier}（${ctx.tierSource === "analysis" ? "Muse 分析判断" : "初步判断，分析生成后以分析档位为准"}）`
          : "暂无法判断",
      detail: isEtf
        ? "ETF 贵贱看跟踪指数估值与场内溢价，个股档位口径不适用。"
        : `${ctx.tierBasis || "档位依据见上方估值区。"}稳健分级只接受低估/合理：技术超卖但估值偏高/高估时不给分批关注。`,
    },
  ];

  return {
    grade,
    summary,
    satisfiedCount: satisfied,
    totalConditions: 5,
    missing: grade === "可分批关注" ? [] : missing,
    basis,
    notices: recentNotices,
    backtestNote: BACKTEST_NOTE,
    disclaimer: RECOMMENDATION_DISCLAIMER,
    asOf: t.date,
  };
}

// Latest 归母净利润同比增速 from a detail payload's financial
// indicators, for the preliminary valuation tier.
function profitGrowthFromDetail(
  payload: z.infer<typeof detailPayload>,
): number | null {
  let growth: number | null = null;
  for (const ability of payload.financial.abilities) {
    for (const indicator of ability.indicators) {
      if (
        (indicator.indexId ===
          "calculate_parent_holder_net_profit_yoy_growth_ratio" ||
          indicator.indexId === "net_profit_yoy_growth_ratio") &&
        indicator.value !== null
      ) {
        const value = Number.parseFloat(indicator.value);
        if (Number.isFinite(value)) growth = value;
      }
    }
  }
  return growth;
}

// ---- 新浪实时行情 (2026-12-17, user request) ----
// List prices （持仓/自选/最近查询） and the detail header price come from
// Sina's public quote endpoint, polled every 4s during trading hours by
// the client; analysis, valuation, technicals and detail stay on 同花顺.
// One batched request for all listed stocks. The endpoint needs a
// finance.sina.com.cn Referer and returns GBK text, one line per stock:
// var hq_str_sz000568="名称,今开,昨收,现价,最高,最低,...,日期,时间,..."
// (prev close = field 2, last price = field 3, date/time = fields
// 30/31). It is an unofficial interface: any failure returns an empty
// quote list with an error note and the client silently falls back to
// the cached 同花顺 prices — never an error page. Quotes are not
// persisted, so the 同花顺 cache stays the fallback of record.
const realtimeQuote = z.object({
  thscode: z.string(),
  price: z.number(),
  prevClose: z.number(),
  changePct: z.number(),
  date: z.string(),
  time: z.string(),
});
type RealtimeQuote = z.infer<typeof realtimeQuote>;

function sinaSymbol(thscode: string): string | null {
  const match = /^(\d{6})\.(SH|SZ|BJ)$/.exec(thscode);
  if (!match) return null;
  const [, ticker, exchange] = match;
  return `${exchange?.toLowerCase()}${ticker}`;
}

async function fetchSinaQuotes(
  thscodes: string[],
): Promise<{ quotes: RealtimeQuote[]; error: string | null }> {
  const bySymbol = new Map<string, string>();
  for (const thscode of thscodes) {
    const symbol = sinaSymbol(thscode);
    if (symbol) bySymbol.set(symbol, thscode);
  }
  if (bySymbol.size === 0) return { quotes: [], error: "没有可查询的代码" };
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), 5000);
  try {
    const response = await fetch(
      `https://hq.sinajs.cn/list=${[...bySymbol.keys()].join(",")}`,
      {
        headers: { Referer: "https://finance.sina.com.cn" },
        signal: controller.signal,
      },
    );
    if (!response.ok) {
      return { quotes: [], error: `新浪行情接口返回 ${response.status}` };
    }
    const bytes = await response.arrayBuffer();
    let text: string;
    try {
      text = new TextDecoder("gbk").decode(bytes);
    } catch {
      // Numeric fields are ASCII; names are unused, so a lossy decode
      // still parses prices correctly.
      text = new TextDecoder("utf-8").decode(bytes);
    }
    const quotes: RealtimeQuote[] = [];
    for (const match of text.matchAll(/hq_str_(\w+)="([^"]*)"/g)) {
      const thscode = bySymbol.get(match[1] ?? "");
      if (!thscode) continue;
      const fields = (match[2] ?? "").split(",");
      const prevClose = Number.parseFloat(fields[2] ?? "");
      const price = Number.parseFloat(fields[3] ?? "");
      // Price 0 = not yet traded today （停牌/未开盘）: skip so the
      // client keeps the 同花顺 cached price instead of showing 0.
      if (!Number.isFinite(price) || price <= 0) continue;
      if (!Number.isFinite(prevClose) || prevClose <= 0) continue;
      quotes.push({
        thscode,
        price,
        prevClose,
        changePct: ((price - prevClose) / prevClose) * 100,
        date: fields[30] ?? "",
        time: fields[31] ?? "",
      });
    }
    return {
      quotes,
      error: quotes.length === 0 ? "新浪行情接口未返回数据" : null,
    };
  } catch (error) {
    return {
      quotes: [],
      error: `新浪行情接口请求失败：${error instanceof Error ? error.message : String(error)}`,
    };
  } finally {
    clearTimeout(timer);
  }
}

// ---- 国家队资金 (2026-12-23, user request; source switched to the
// exchanges the same day at his 「换，先验证交易所直连再改卡片」) ----
// Second-layer 国家队 data: daily ETF total-share changes for the six
// broad-base groups （沪深300 / 上证50 / 中证500 / 中证1000 / 创业板 /
// 科创50; 19 ETFs, composition verified against the previous source's
// grouping). Shares now come straight from the exchanges' public
// daily disclosures, fetched server-side (no credential, like the
// Sina quote fetch):
// - SSE: query.sse.com.cn commonQuery ETF规模 table (STAT_DATE /
//   SEC_CODE / TOT_VOL in 万份； needs an sse.com.cn Referer). The
//   securityCode parameter is ignored, so the full table is fetched
//   (pageSize 2000) and filtered by SEC_CODE here.
// - SZSE: szse.cn ShowReport catalog 1945, one request per ETF
//   (dqgm in 万份 with thousands separators; needs an szse.cn
//   Referer), concurrency capped at 3.
// Verified 2026-12-23 evening: SSE STAT_DATE 2026-12-22, and the six
// group totals summed from the 19 exchange values matched the
// previous source's 2026-12-22 totals exactly (diff 0.00亿份 per
// group). One trap found in that verification: SZSE's subname date
// label rolls to the current calendar day in the evening while dqgm
// still holds the previous clearing day's values (label 2026-12-23,
// values summing to the 2026-12-22 totals), so the label is never
// trusted as the data date — SSE's STAT_DATE is the data date, and
// consistency guards (below) refuse to settle a mixed-date snapshot.
// History: the 771-day daily series accumulated under the previous
// source is kept as the base in the meta table
// (national_team_history_v1: dates + per-group shares/flows + the
// latest per-ETF snapshot). One-time seeding on first run after the
// switch reads the legacy gjdrb cache and/or its public series.json
// (the only remaining gjdrb read; it also supplies the historical
// daily flows the 20-day sum needs, validated by composition and by
// overlap against the legacy cache). After seeding, each new trading
// day's exchange snapshot is appended (deduped by date); the
// exchanges only serve the current snapshot, so a weekday-morning
// scheduled refresh plus on-open fetches keep the series gap-free.
// Flows are self-computed per ETF: Σ Δshares × that day's close
// (Sina quotes; prevClose only when a Sina daily-K check proves the
// quote date is the next trading day after the share date). Per-ETF
// matters: within 中证500 the three ETFs trade at ~6.5/2.6/3.7 yuan,
// so a group-average price can flip the sign of the day flow
// (2026-12-22 group Δshares +1.98亿份 but true flow -15.5亿）. When
// prices or the previous per-ETF snapshot are unavailable the flow
// is null and the card shows the share change instead, labeled —
// numbers are never invented. The old 46-ETF day total + historical
// percentile cannot be computed from the exchange口径， so the
// conclusion line now shows the six-group day sum. 口径： total
// shares are ALL holders combined and money figures are
// share-change × close estimates, so the card must never present
// them as 国家队持仓/买卖 itself.
const NATIONAL_TEAM_SSE_URL =
  "https://query.sse.com.cn/commonQuery.do?isPagination=true&pageHelp.pageSize=2000&pageHelp.pageNo=1&pageHelp.beginPage=1&pageHelp.cacheSize=1&pageHelp.endPage=5&sqlId=COMMON_SSE_ZQPZ_ETFZL_XXPL_ETFGM_SEARCH_L&fundType=1";
const nationalTeamSzseUrl = (code: string) =>
  `https://www.szse.cn/api/report/ShowReport/data?SHOWTYPE=JSON&CATALOGID=1945&TABKEY=tab1&PAGENO=1&txtQueryKeyAndJC=${code}`;
// One-time history seed only (see block comment); never read again
// once the history store is seeded.
const NATIONAL_TEAM_SEED_SERIES_URL =
  "https://www.gjdrb.com/guojiadui/data/series.json";
const NATIONAL_TEAM_HISTORY_KEY = "national_team_history_v1";
const NATIONAL_TEAM_LEGACY_CACHE_KEY = "national_team_etf_v2";
// Failed/mixed attempts retry at most this often on open (manual
// 刷新 and the weekday scheduled refresh bypass it), so an exchange
// outage or the evening mixed-date window never hammers the source.
const NATIONAL_TEAM_ATTEMPT_THROTTLE_MS = 2 * 60 * 60 * 1000;

type NationalTeamEtf = { code: string; exchange: "SH" | "SZ" };
const NATIONAL_TEAM_GROUPS: { name: string; etfs: NationalTeamEtf[] }[] = [
  {
    name: "沪深300",
    etfs: [
      { code: "510300", exchange: "SH" },
      { code: "510310", exchange: "SH" },
      { code: "510330", exchange: "SH" },
      { code: "159919", exchange: "SZ" },
    ],
  },
  {
    name: "上证50",
    etfs: [
      { code: "510050", exchange: "SH" },
      { code: "510100", exchange: "SH" },
    ],
  },
  {
    name: "中证500",
    etfs: [
      { code: "510500", exchange: "SH" },
      { code: "159922", exchange: "SZ" },
      { code: "512500", exchange: "SH" },
    ],
  },
  {
    name: "中证1000",
    etfs: [
      { code: "512100", exchange: "SH" },
      { code: "560010", exchange: "SH" },
      { code: "159845", exchange: "SZ" },
      { code: "159629", exchange: "SZ" },
    ],
  },
  {
    name: "创业板",
    etfs: [
      { code: "159915", exchange: "SZ" },
      { code: "159952", exchange: "SZ" },
      { code: "159977", exchange: "SZ" },
    ],
  },
  {
    name: "科创50",
    etfs: [
      { code: "588000", exchange: "SH" },
      { code: "588080", exchange: "SH" },
      { code: "588050", exchange: "SH" },
    ],
  },
];
const NATIONAL_TEAM_ETFS: NationalTeamEtf[] = NATIONAL_TEAM_GROUPS.flatMap(
  (group) => group.etfs,
);

const nationalTeamGroup = z.object({
  name: z.string(),
  etfCount: z.number(),
  // 亿份， summed from the exchanges' per-ETF 万份 disclosures.
  totalSharesYi: z.number(),
  // 亿元， Σ per-ETF Δshares × close; null when prices or the
  // previous per-ETF snapshot are unavailable (card then shows the
  // share change, labeled 亿份）.
  dayFlowYi: z.number().nullable(),
  flow20Yi: z.number().nullable(),
  dayShareChangeYi: z.number().nullable(),
  flow20ShareChangeYi: z.number().nullable(),
  // Daily total shares （亿份） aligned with historyDates, oldest
  // first (seeded history base + exchange-appended days).
  historyShares: z.array(z.number().nullable()).nullable(),
});
const nationalTeamPayload = z.object({
  // yyyy-mm-dd, the trading day the shares belong to (SSE STAT_DATE).
  dataDate: z.string(),
  groups: z.array(nationalTeamGroup),
  historyDates: z.array(z.string()).nullable(),
  // Six-group sums; null when any group's flow is null (the share
  // change sum is served alongside as the honest fallback).
  total20Yi: z.number().nullable(),
  total20ShareChangeYi: z.number().nullable(),
  daySixYi: z.number().nullable(),
  daySixShareChangeYi: z.number().nullable(),
  source: z.string(),
});
type NationalTeamPayload = z.infer<typeof nationalTeamPayload>;

// Persistent history store in the meta table. flows[i] is the
// estimated net subscription （亿元） on dates[i] (seeded historical
// flows, then self-computed per-ETF); snapshot is the latest settled
// per-ETF share set, the base for the next day's Δshares.
const nationalTeamHistoryStore = z.object({
  seeded: z.boolean(),
  dates: z.array(z.string()),
  groups: z.record(
    z.string(),
    z.object({
      shares: z.array(z.number().nullable()),
      flows: z.array(z.number().nullable()),
    }),
  ),
  snapshot: z
    .object({
      date: z.string(),
      sharesByCode: z.record(z.string(), z.number()),
      closeByCode: z.record(z.string(), z.number().nullable()),
    })
    .nullable(),
  lastAttemptAt: z.string().nullable(),
  settledAt: z.string().nullable(),
});
type NationalTeamHistoryStore = z.infer<typeof nationalTeamHistoryStore>;

function round1(value: number): number {
  return Math.round(value * 10) / 10;
}
function round2(value: number): number {
  return Math.round(value * 100) / 100;
}

async function fetchJsonWithTimeout(
  url: string,
  headers: Record<string, string>,
  timeoutMs: number,
): Promise<unknown> {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  try {
    const response = await fetch(url, { headers, signal: controller.signal });
    if (!response.ok) throw new Error(`HTTP ${response.status}`);
    return (await response.json()) as unknown;
  } catch (error) {
    if (error instanceof Error && error.name === "AbortError") {
      throw new Error("请求超时");
    }
    throw error;
  } finally {
    clearTimeout(timer);
  }
}

const EXCHANGE_HEADERS = {
  "User-Agent":
    "Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) AppleWebKit/605.1.15",
  Accept: "application/json",
};

type ExchangeSnapshot = {
  // SSE STAT_DATE, the authoritative share date.
  dataDate: string;
  // SZSE subname label (rolls ahead of the values in the evening;
  // only used as a staleness signal, never as the data date).
  szLabelDate: string | null;
  sharesByCode: Record<string, number>;
  groupTotals: Record<string, number>;
};

async function fetchSseShares(): Promise<{
  dataDate: string;
  sharesByCode: Record<string, number>;
}> {
  const raw = await fetchJsonWithTimeout(
    NATIONAL_TEAM_SSE_URL,
    { ...EXCHANGE_HEADERS, Referer: "https://www.sse.com.cn/" },
    25000,
  );
  const rows = (
    raw as { pageHelp?: { data?: unknown } } | null
  )?.pageHelp?.data;
  if (!Array.isArray(rows)) throw new Error("上交所返回结构变化");
  const wanted = new Set(
    NATIONAL_TEAM_ETFS.filter((etf) => etf.exchange === "SH").map(
      (etf) => etf.code,
    ),
  );
  const sharesByCode: Record<string, number> = {};
  let dataDate: string | null = null;
  for (const row of rows as Record<string, unknown>[]) {
    const code = typeof row.SEC_CODE === "string" ? row.SEC_CODE : "";
    if (!wanted.has(code)) continue;
    const statDate = typeof row.STAT_DATE === "string" ? row.STAT_DATE : "";
    const totVol = Number.parseFloat(String(row.TOT_VOL ?? ""));
    if (!/^\d{4}-\d{2}-\d{2}$/.test(statDate)) {
      throw new Error("上交所数据日期异常");
    }
    if (!Number.isFinite(totVol) || totVol <= 0) {
      throw new Error(`上交所 ${code} 份额异常`);
    }
    if (dataDate !== null && dataDate !== statDate) {
      throw new Error("上交所各ETF数据日期不一致");
    }
    dataDate = statDate;
    sharesByCode[code] = totVol / 10000; // 万份 -> 亿份
  }
  if (dataDate === null || Object.keys(sharesByCode).length !== wanted.size) {
    throw new Error("上交所份额表缺少目标ETF");
  }
  return { dataDate, sharesByCode };
}

async function fetchSzseShares(): Promise<{
  labelDate: string | null;
  sharesByCode: Record<string, number>;
}> {
  const codes = NATIONAL_TEAM_ETFS.filter(
    (etf) => etf.exchange === "SZ",
  ).map((etf) => etf.code);
  const sharesByCode: Record<string, number> = {};
  let labelDate: string | null = null;
  // One request per ETF on SZSE; cap concurrency at 3.
  for (let i = 0; i < codes.length; i += 3) {
    const batch = codes.slice(i, i + 3);
    const results = await Promise.all(
      batch.map(async (code) => {
        const raw = await fetchJsonWithTimeout(
          nationalTeamSzseUrl(code),
          { ...EXCHANGE_HEADERS, Referer: "https://www.szse.cn/" },
          20000,
        );
        const first = Array.isArray(raw) ? (raw[0] as Record<string, unknown>) : null;
        const metadata = first?.metadata as Record<string, unknown> | undefined;
        const data = first?.data;
        const row = Array.isArray(data)
          ? (data[0] as Record<string, unknown> | undefined)
          : undefined;
        const dqgm = Number.parseFloat(
          String(row?.dqgm ?? "").replace(/,/g, ""),
        );
        if (!Number.isFinite(dqgm) || dqgm <= 0) {
          throw new Error(`深交所 ${code} 份额异常`);
        }
        const subname =
          typeof metadata?.subname === "string" ? metadata.subname : null;
        return { code, sharesYi: dqgm / 10000, subname };
      }),
    );
    for (const result of results) {
      sharesByCode[result.code] = result.sharesYi;
      if (
        result.subname &&
        /^\d{4}-\d{2}-\d{2}$/.test(result.subname) &&
        (labelDate === null || result.subname < labelDate)
      ) {
        labelDate = result.subname;
      }
    }
  }
  if (Object.keys(sharesByCode).length !== codes.length) {
    throw new Error("深交所份额缺少目标ETF");
  }
  return { labelDate, sharesByCode };
}

async function fetchExchangeSnapshot(): Promise<{
  snapshot: ExchangeSnapshot | null;
  error: string | null;
}> {
  try {
    const [sse, szse] = await Promise.all([
      fetchSseShares(),
      fetchSzseShares(),
    ]);
    const sharesByCode = { ...sse.sharesByCode, ...szse.sharesByCode };
    const groupTotals: Record<string, number> = {};
    for (const group of NATIONAL_TEAM_GROUPS) {
      let total = 0;
      for (const etf of group.etfs) {
        const shares = sharesByCode[etf.code];
        if (shares === undefined) throw new Error(`缺少 ${etf.code} 份额`);
        total += shares;
      }
      groupTotals[group.name] = round2(total);
    }
    return {
      snapshot: {
        dataDate: sse.dataDate,
        szLabelDate: szse.labelDate,
        sharesByCode,
        groupTotals,
      },
      error: null,
    };
  } catch (error) {
    return {
      snapshot: null,
      error: `交易所份额请求失败：${error instanceof Error ? error.message : String(error)}`,
    };
  }
}

// Close price per ETF on the share date, from Sina (the space's
// existing quote source). Quote date == share date: price is the
// close (shares only publish after the close). Quote date after the
// share date: prevClose is the share date's close only if the quote
// date is the very next trading day, proven with one daily-K lookup
// (510300) instead of assuming calendar adjacency. Anything else
// yields nulls and the card falls back to share changes.
async function fetchEtfCloses(
  dataDate: string,
): Promise<Record<string, number | null>> {
  const closes: Record<string, number | null> = {};
  for (const etf of NATIONAL_TEAM_ETFS) closes[etf.code] = null;
  const { quotes } = await fetchSinaQuotes(
    NATIONAL_TEAM_ETFS.map((etf) => `${etf.code}.${etf.exchange}`),
  );
  const byCode = new Map<string, RealtimeQuote>();
  for (const quote of quotes) byCode.set(quote.thscode.slice(0, 6), quote);
  const reference = byCode.get("510300");
  if (!reference) return closes;
  let usePrevClose: boolean | null = null;
  if (reference.date === dataDate) {
    usePrevClose = false;
  } else if (reference.date > dataDate) {
    try {
      const raw = await fetchJsonWithTimeout(
        "https://money.finance.sina.com.cn/quotes_service/api/json_v2.php/CN_MarketData.getKLineData?symbol=sh510300&scale=240&ma=no&datalen=10",
        { Referer: "https://finance.sina.com.cn/", "User-Agent": "Mozilla/5.0" },
        8000,
      );
      const days = Array.isArray(raw)
        ? (raw as Record<string, unknown>[]).map((row) => String(row.day ?? ""))
        : [];
      const idx = days.indexOf(reference.date);
      if (idx > 0 && days[idx - 1] === dataDate) usePrevClose = true;
    } catch {
      usePrevClose = null;
    }
  }
  if (usePrevClose === null) return closes;
  for (const etf of NATIONAL_TEAM_ETFS) {
    const quote = byCode.get(etf.code);
    if (!quote || quote.date !== reference.date) continue;
    const close = usePrevClose ? quote.prevClose : quote.price;
    if (Number.isFinite(close) && close > 0) closes[etf.code] = close;
  }
  return closes;
}

// ---- one-time history seeding (legacy cache / series.json) ----
type NationalTeamSeed = {
  dates: string[];
  groups: Record<
    string,
    { shares: (number | null)[]; flows: (number | null)[] }
  >;
};

function validSeedDates(dates: unknown): dates is string[] {
  return (
    Array.isArray(dates) &&
    dates.length >= 30 &&
    dates.every(
      (d, i) =>
        typeof d === "string" &&
        /^\d{4}-\d{2}-\d{2}$/.test(d) &&
        (i === 0 || (dates[i - 1] as string) < d),
    )
  );
}

async function readLegacySeed(ctx: Ctx): Promise<NationalTeamSeed | null> {
  const db = ctx.db<typeof schema>();
  const rows = await db
    .select()
    .from(schema.meta)
    .where(eq(schema.meta.key, NATIONAL_TEAM_LEGACY_CACHE_KEY))
    .limit(1);
  if (!rows[0]) return null;
  try {
    const parsed = JSON.parse(rows[0].value) as {
      payload?: {
        historyDates?: unknown;
        groups?: { name?: unknown; historyShares?: unknown }[];
      };
    };
    const dates = parsed.payload?.historyDates;
    if (!validSeedDates(dates)) return null;
    const groups: NationalTeamSeed["groups"] = {};
    for (const group of NATIONAL_TEAM_GROUPS) {
      const entry = parsed.payload?.groups?.find(
        (g) => g.name === group.name,
      );
      const shares = entry?.historyShares;
      if (!Array.isArray(shares) || shares.length !== dates.length) {
        return null;
      }
      groups[group.name] = {
        shares: shares.map((value) =>
          typeof value === "number" && Number.isFinite(value) && value > 0
            ? round2(value)
            : null,
        ),
        flows: dates.map(() => null),
      };
    }
    return { dates, groups };
  } catch {
    return null;
  }
}

async function fetchSeriesSeed(): Promise<NationalTeamSeed | null> {
  try {
    const raw = (await fetchJsonWithTimeout(
      NATIONAL_TEAM_SEED_SERIES_URL,
      { ...EXCHANGE_HEADERS },
      10000,
    )) as { dates?: unknown; groups?: Record<string, unknown> } | null;
    const dates = raw?.dates;
    if (!validSeedDates(dates) || !raw?.groups) return null;
    const groups: NationalTeamSeed["groups"] = {};
    for (const group of NATIONAL_TEAM_GROUPS) {
      const entry = raw.groups[group.name] as
        | { shares?: unknown; flow?: unknown; codes?: unknown }
        | undefined;
      // Composition must match ours exactly, or the seeded history
      // would silently describe a different basket.
      const codes = Array.isArray(entry?.codes)
        ? entry.codes.map((code) => String(code)).sort()
        : [];
      const ours = group.etfs.map((etf) => etf.code).sort();
      if (JSON.stringify(codes) !== JSON.stringify(ours)) return null;
      if (
        !Array.isArray(entry?.shares) ||
        entry.shares.length !== dates.length ||
        !Array.isArray(entry?.flow) ||
        entry.flow.length !== dates.length
      ) {
        return null;
      }
      groups[group.name] = {
        shares: entry.shares.map((value) =>
          typeof value === "number" && Number.isFinite(value) && value > 0
            ? round2(value)
            : null,
        ),
        flows: entry.flow.map((value) =>
          typeof value === "number" && Number.isFinite(value)
            ? round2(value)
            : null,
        ),
      };
    }
    return { dates, groups };
  } catch {
    return null;
  }
}

// Prefer the series seed (it carries historical daily flows); fall
// back to the legacy cache (shares only) when the series is
// unreachable or disagrees with the cache at the cache's tail date.
async function fetchNationalTeamSeed(
  ctx: Ctx,
): Promise<NationalTeamSeed | null> {
  const [legacy, series] = await Promise.all([
    readLegacySeed(ctx),
    fetchSeriesSeed(),
  ]);
  if (series && legacy) {
    const legacyTail = legacy.dates[legacy.dates.length - 1] ?? "";
    const idx = series.dates.indexOf(legacyTail);
    if (idx < 0) return legacy;
    for (const group of NATIONAL_TEAM_GROUPS) {
      const legacyValue =
        legacy.groups[group.name]?.shares[legacy.dates.length - 1];
      const seriesValue = series.groups[group.name]?.shares[idx];
      if (
        legacyValue === null ||
        legacyValue === undefined ||
        seriesValue === null ||
        seriesValue === undefined ||
        Math.abs(legacyValue - seriesValue) > 0.05
      ) {
        return legacy;
      }
    }
    return series;
  }
  return series ?? legacy;
}

function storeFromSeed(seed: NationalTeamSeed): NationalTeamHistoryStore {
  return {
    seeded: true,
    dates: seed.dates,
    groups: seed.groups,
    snapshot: null,
    lastAttemptAt: null,
    settledAt: null,
  };
}

// Merge a seed under a store that started accumulating from the
// exchanges before seeding succeeded: seed-only dates are prepended,
// overlapping dates keep the exchange-sourced shares and only fill
// missing flows. Returns null when overlap values disagree.
function mergeSeedIntoStore(
  store: NationalTeamHistoryStore,
  seed: NationalTeamSeed,
): NationalTeamHistoryStore | null {
  const storeIndex = new Map(store.dates.map((date, i) => [date, i]));
  for (let i = 0; i < seed.dates.length; i += 1) {
    const date = seed.dates[i] ?? "";
    const existing = storeIndex.get(date);
    if (existing === undefined) continue;
    for (const group of NATIONAL_TEAM_GROUPS) {
      const seedValue = seed.groups[group.name]?.shares[i];
      const storeValue = store.groups[group.name]?.shares[existing];
      if (
        seedValue !== null &&
        seedValue !== undefined &&
        storeValue !== null &&
        storeValue !== undefined &&
        Math.abs(seedValue - storeValue) > 0.05
      ) {
        return null;
      }
    }
  }
  const dates: string[] = [];
  const groups: NationalTeamHistoryStore["groups"] = {};
  for (const group of NATIONAL_TEAM_GROUPS) {
    groups[group.name] = { shares: [], flows: [] };
  }
  const push = (
    date: string,
    pick: (
      groupName: string,
    ) => { shares: number | null; flows: number | null },
  ) => {
    dates.push(date);
    for (const group of NATIONAL_TEAM_GROUPS) {
      const values = pick(group.name);
      groups[group.name]?.shares.push(values.shares);
      groups[group.name]?.flows.push(values.flows);
    }
  };
  for (let i = 0; i < seed.dates.length; i += 1) {
    const date = seed.dates[i] ?? "";
    if (storeIndex.has(date)) continue;
    push(date, (name) => ({
      shares: seed.groups[name]?.shares[i] ?? null,
      flows: seed.groups[name]?.flows[i] ?? null,
    }));
  }
  for (let i = 0; i < store.dates.length; i += 1) {
    const date = store.dates[i] ?? "";
    const seedIdx = seed.dates.indexOf(date);
    push(date, (name) => ({
      shares: store.groups[name]?.shares[i] ?? null,
      flows:
        store.groups[name]?.flows[i] ??
        (seedIdx >= 0 ? (seed.groups[name]?.flows[seedIdx] ?? null) : null),
    }));
  }
  return { ...store, seeded: true, dates, groups };
}

async function readNationalTeamStore(
  ctx: Ctx,
): Promise<NationalTeamHistoryStore | null> {
  const db = ctx.db<typeof schema>();
  const rows = await db
    .select()
    .from(schema.meta)
    .where(eq(schema.meta.key, NATIONAL_TEAM_HISTORY_KEY))
    .limit(1);
  if (!rows[0]) return null;
  try {
    const parsed = nationalTeamHistoryStore.safeParse(
      JSON.parse(rows[0].value),
    );
    if (!parsed.success || parsed.data.dates.length === 0) return null;
    return parsed.data;
  } catch {
    return null;
  }
}

async function writeNationalTeamStore(
  ctx: Ctx,
  store: NationalTeamHistoryStore,
): Promise<void> {
  const db = ctx.db<typeof schema>();
  const value = JSON.stringify(store);
  await db
    .insert(schema.meta)
    .values({ key: NATIONAL_TEAM_HISTORY_KEY, value })
    .onConflictDoUpdate({ target: schema.meta.key, set: { value } });
}

function nationalTeamPayloadFromStore(
  store: NationalTeamHistoryStore,
): NationalTeamPayload {
  const tail = store.dates.length - 1;
  const groups = NATIONAL_TEAM_GROUPS.map((group) => {
    const series = store.groups[group.name] ?? { shares: [], flows: [] };
    const totalSharesYi = series.shares[tail] ?? 0;
    const prevShares = tail > 0 ? series.shares[tail - 1] : null;
    const shares20Ago = tail >= 20 ? series.shares[tail - 20] : null;
    const dayFlow = series.flows[tail] ?? null;
    let flow20: number | null = null;
    if (tail >= 19) {
      let sum = 0;
      let complete = true;
      for (let i = tail - 19; i <= tail; i += 1) {
        const flow = series.flows[i];
        if (flow === null || flow === undefined) {
          complete = false;
          break;
        }
        sum += flow;
      }
      if (complete) flow20 = round1(sum);
    }
    return {
      name: group.name,
      etfCount: group.etfs.length,
      totalSharesYi,
      dayFlowYi: dayFlow === null ? null : round1(dayFlow),
      flow20Yi: flow20,
      dayShareChangeYi:
        prevShares === null || prevShares === undefined
          ? null
          : round2(totalSharesYi - prevShares),
      flow20ShareChangeYi:
        shares20Ago === null || shares20Ago === undefined
          ? null
          : round2(totalSharesYi - shares20Ago),
      historyShares: series.shares,
    };
  });
  const sumOrNull = (values: (number | null)[]): number | null =>
    values.some((value) => value === null)
      ? null
      : round1(
          values.reduce<number>((sum, value) => sum + (value ?? 0), 0),
        );
  return {
    dataDate: store.dates[tail] ?? "",
    groups,
    historyDates: store.dates,
    total20Yi: sumOrNull(groups.map((group) => group.flow20Yi)),
    total20ShareChangeYi: sumOrNull(
      groups.map((group) => group.flow20ShareChangeYi),
    ),
    daySixYi: sumOrNull(groups.map((group) => group.dayFlowYi)),
    daySixShareChangeYi: sumOrNull(
      groups.map((group) => group.dayShareChangeYi),
    ),
    source: "沪深交易所每日份额",
  };
}


export const Actions = {
  getHome: defineAction({
    description:
      "Lists the user's holdings, watchlist （自选） groups with their stocks and latest per-group briefing, recently viewed stocks, and the latest pre-market briefing.",
    request: z.object({}),
    response: z.object({
      holdings: z.array(homeStock),
      favorites: z.array(homeStock),
      groups: z.array(watchlistGroupOut),
      recent: z.array(homeStock),
      latestBriefing: briefingOut.nullable(),
      briefingCount: z.number(),
    }),
    async handler(ctx) {
      const db = ctx.db<typeof schema>();
      await seedHoldingsOnce(ctx);
      await ensureWatchlist(ctx);
      // Independent reads in parallel; group briefings fetch only the
      // latest row per group (bodies are long and accumulate), and the
      // briefing total is a COUNT instead of loading every briefing.
      const [rows, members, groupRows, latestGroupBriefingIds, briefings, briefingTotal, analysisTiers] =
        await Promise.all([
          db
            .select()
            .from(schema.stocks)
            .orderBy(desc(schema.stocks.lastViewedAt)),
          db.select().from(schema.watchlistMembers),
          db
            .select()
            .from(schema.watchlistGroups)
            .orderBy(schema.watchlistGroups.sort, schema.watchlistGroups.id),
          db
            .select({ id: max(schema.groupBriefings.id) })
            .from(schema.groupBriefings)
            .groupBy(schema.groupBriefings.groupId),
          db
            .select()
            .from(schema.briefings)
            .orderBy(desc(schema.briefings.id))
            .limit(1),
          db.select({ value: count() }).from(schema.briefings),
          // Cached analysis tiers, for the valuation badge next to
          // each name in the holdings / watchlist lists.
          analysisTierByCode(ctx),
        ]);
      const latestIds = latestGroupBriefingIds
        .map((r) => r.id)
        .filter((id): id is number => id !== null);
      const groupBriefingRows = latestIds.length
        ? await db
            .select()
            .from(schema.groupBriefings)
            .where(inArray(schema.groupBriefings.id, latestIds))
        : [];
      const groupIdsByCode = new Map<string, number[]>();
      for (const m of members) {
        const list = groupIdsByCode.get(m.thscode) ?? [];
        list.push(m.groupId);
        groupIdsByCode.set(m.thscode, list);
      }
      const mapped = rows.map((row) => ({
        thscode: row.thscode,
        ticker: row.ticker,
        name: row.name,
        exchange: row.exchange,
        assetType: row.assetType,
        isFavorite: (groupIdsByCode.get(row.thscode)?.length ?? 0) > 0,
        isHolding: row.isHolding === 1,
        holdingSort: row.holdingSort,
        lastViewedAt: row.lastViewedAt?.toISOString() ?? null,
        favLastPrice: row.favLastPrice,
        favChangePct: row.favChangePct,
        favUpdatedAt: row.favUpdatedAt?.toISOString() ?? null,
        groupIds: groupIdsByCode.get(row.thscode) ?? [],
        ...listTier(row, analysisTiers.get(row.thscode) ?? null),
      }));
      const byCode = new Map(mapped.map((s) => [s.thscode, s]));
      const groups = groupRows.map((g) => {
        const stocks = members
          .filter((m) => m.groupId === g.id)
          .sort((a, b) => a.sort - b.sort)
          .map((m) => byCode.get(m.thscode))
          .filter((s): s is NonNullable<typeof s> => Boolean(s));
        const latest = groupBriefingRows.find((b) => b.groupId === g.id);
        return {
          id: g.id,
          name: g.name,
          stocks,
          latestBriefing: latest
            ? {
                id: latest.id,
                title: latest.title,
                summary: latest.summary,
                body: latest.body,
                generatedAt: latest.generatedAt.toISOString(),
              }
            : null,
        };
      });
      const latest = briefings[0];
      return {
        holdings: mapped
          .filter((s) => s.isHolding)
          .sort((a, b) => a.holdingSort - b.holdingSort),
        favorites: mapped.filter((s) => s.isFavorite),
        groups,
        recent: mapped.filter((s) => s.lastViewedAt).slice(0, 20),
        latestBriefing: latest
          ? {
              id: latest.id,
              title: latest.title,
              summary: latest.summary,
              body: latest.body,
              source: latest.source,
              generatedAt: latest.generatedAt.toISOString(),
            }
          : null,
        briefingCount: briefingTotal[0]?.value ?? 0,
      };
    },
  }),

  // The briefing card reads through its own small query, NOT getHome
  // (2026-12-18 pass 8, 点击生成简报数据获取到后还是会刷新）: while the
  // briefing rode the home payload, its landing replaced home.data
  // identity and re-rendered the whole App tree behind the card —
  // slice sharing kept the other sections' props identical, but the
  // page still repainted on the phone. saveBriefing now invalidates
  // only ["briefing"], so a landing touches the briefing card alone;
  // App, holdings, tabs and the sector board never re-render.
  getBriefing: defineAction({
    description:
      "Returns the latest pre-market briefing （市场研判 / 重要资讯 / 持仓动向） or null. The briefing card polls this through its own query so a new briefing landing never re-renders the rest of the home page.",
    request: z.object({}),
    response: z.object({ briefing: briefingOut.nullable() }),
    async handler(ctx) {
      const db = ctx.db<typeof schema>();
      const rows = await db
        .select()
        .from(schema.briefings)
        .orderBy(desc(schema.briefings.id))
        .limit(1);
      const latest = rows[0];
      return {
        briefing: latest
          ? {
              id: latest.id,
              title: latest.title,
              summary: latest.summary,
              body: latest.body,
              source: latest.source,
              generatedAt: latest.generatedAt.toISOString(),
            }
          : null,
      };
    },
  }),

  getGroupBriefing: defineAction({
    description:
      "Returns the latest briefing for one watchlist （自选） group or null. Read through its own per-group query so a group briefing landing never re-renders the rest of the page.",
    request: z.object({ groupId: z.number().int().positive() }),
    response: z.object({ briefing: briefingOut.nullable() }),
    async handler(ctx, args) {
      const db = ctx.db<typeof schema>();
      const rows = await db
        .select()
        .from(schema.groupBriefings)
        .where(eq(schema.groupBriefings.groupId, args.groupId))
        .orderBy(desc(schema.groupBriefings.id))
        .limit(1);
      const latest = rows[0];
      return {
        briefing: latest
          ? {
              id: latest.id,
              title: latest.title,
              summary: latest.summary,
              body: latest.body,
              source: "manual",
              generatedAt: latest.generatedAt.toISOString(),
            }
          : null,
      };
    },
  }),

  // List fallback prices + valuation tier badges through their own
  // small query, NOT getHome (2026-12-18 pass 9, 进入页面默认会去刷新
  // 持仓列表，刷新完后也会刷新）: entering the page auto-started the
  // 同花顺 price job whenever the cached fallback was over 5 minutes
  // old, and its landing invalidated ["home"], so ~a minute after
  // opening, the whole home payload was re-read and the page repainted
  // behind the holdings list — the same mechanism pass 8 removed from
  // the briefing card. savePrices (and the detail/analysis saves that
  // also move badge inputs) now invalidate only ["list-prices"]; the
  // client writes the result into per-code stores, so a landing
  // repaints only the price cells / tier badges that actually moved
  // and App, holdings, tabs, briefing and sector board never
  // re-render. getHome still seeds the same fields for first paint.
  getListPrices: defineAction({
    description:
      "Returns the cached 同花顺 fallback price, change percent and valuation tier badge for every tracked stock. Read through its own small query so a background price/valuation refresh landing updates only the moved price cells and badges, never the whole home page.",
    request: z.object({}),
    response: z.object({
      items: z.array(
        z.object({
          thscode: z.string(),
          favLastPrice: num,
          favChangePct: num,
          favUpdatedAt: z.string().nullable(),
          valuationTier: z
            .enum(["低估", "合理", "偏高", "高估", "不适用"])
            .nullable(),
          valuationTierSource: z
            .enum(["analysis", "preliminary"])
            .nullable(),
        }),
      ),
    }),
    async handler(ctx) {
      const db = ctx.db<typeof schema>();
      const [rows, analysisTiers] = await Promise.all([
        db.select().from(schema.stocks),
        analysisTierByCode(ctx),
      ]);
      return {
        items: rows.map((row) => ({
          thscode: row.thscode,
          favLastPrice: row.favLastPrice,
          favChangePct: row.favChangePct,
          favUpdatedAt: row.favUpdatedAt?.toISOString() ?? null,
          ...listTier(row, analysisTiers.get(row.thscode) ?? null),
        })),
      };
    },
  }),

  searchStocks: defineAction({
    description:
      "Searches A-share stocks by code or name via 同花顺 ticker search. Returns cached results (24h) or starts a background fetch job to poll with getJob.",
    request: z.object({ q: z.string().trim().min(1).max(30) }),
    response: z.object({
      status: jobStatus,
      jobId: z.number().nullable(),
      query: z.string(),
      fromCache: z.boolean(),
      fetchedAt: z.string().nullable(),
      items: z.array(searchItem),
      error: z.string().nullable(),
    }),
    async handler(ctx, args) {
      const db = ctx.db<typeof schema>();
      const query = args.q.trim();
      const cached = await db
        .select()
        .from(schema.searchCache)
        .where(eq(schema.searchCache.query, query))
        .limit(1);
      const hit = cached[0];
      if (hit && Date.now() - hit.fetchedAt.getTime() < SEARCH_CACHE_MS) {
        return {
          status: "done" as const,
          jobId: null,
          query,
          fromCache: true,
          fetchedAt: hit.fetchedAt.toISOString(),
          items: z.array(searchItem).parse(JSON.parse(hit.payload)),
          error: null,
        };
      }
      const job = await startJob(ctx, "search", query, (jobId) =>
        searchTaskMessage(jobId, query),
      );
      return {
        status: job.status,
        jobId: job.id,
        query,
        fromCache: false,
        fetchedAt: null,
        items: [],
        error: job.error,
      };
    },
  }),

  getStockDetail: defineAction({
    description:
      "Returns quote snapshot, 1-year daily bars, valuation, financial indicators and the conservative 稳健推荐与依据 module for one A-share stock from 同花顺: technical indicators (MACD, Bollinger with lower-band reclaim confirmation, 神奇九转, volume ratio, turnover rate today vs 60-day mean with position-aware reading — 低位放大/高位骤增派发/地量磨底， reference only, OBV 10-day trend and ATR(14) contraction/expansion shown for reference only (20-stock sample: OBV 上升 win 69%/+5.83% n=42, ATR 收缩 win 66%/+3.56%; but the 2026-12-15 retest on 9 A-share holdings over ~5 years did not validate the gain — win 57% with OBV/ATR vs 64% without — so they never affect grading), MA5/10/20/60/120, deviation from MA60, distance from the 60-day high) computed from forward-adjusted daily bars, graded 可分批关注 only when reclaim + deep deviation + MACD histogram strengthening + no major-negative notices in 5 days + valuation tier 低估/合理 all hold （高9/零轴上死叉 override to 谨慎/减仓警示）, with every basis item and backtest evidence spelled out. Serves the 10-minute cache unless force is set; otherwise starts a background fetch job to poll with getJob, returning any stale cache meanwhile.",
    request: stockRef.extend({ force: z.boolean().default(false) }),
    response: z.object({
      status: jobStatus,
      jobId: z.number().nullable(),
      detail: detailResponse.nullable(),
      error: z.string().nullable(),
    }),
    async handler(ctx, args) {
      const db = ctx.db<typeof schema>();
      const ref: StockRef = {
        thscode: args.thscode,
        ticker: args.ticker,
        name: args.name,
        exchange: args.exchange,
        assetType: args.assetType,
      };
      const [, cached, analysisRows, boardRows] = await Promise.all([
        touchStock(ctx, ref, true),
        db
          .select()
          .from(schema.detailCache)
          .where(eq(schema.detailCache.thscode, ref.thscode))
          .limit(1),
        db
          .select()
          .from(schema.analyses)
          .where(eq(schema.analyses.thscode, ref.thscode))
          .limit(1),
        db
          .select()
          .from(schema.sectorBoards)
          .orderBy(desc(schema.sectorBoards.id))
          .limit(1),
      ]);
      const hit = cached[0];
      const payload = hit
        ? detailPayload.parse(JSON.parse(hit.payload))
        : null;
      // Valuation tier for the grading: cached Muse analysis wins, else
      // the preliminary PE/PB/PEG tier from this detail payload — the
      // same judgment the detail page banner shows.
      let tier: ValuationTier | null = null;
      let tierSource: "analysis" | "preliminary" | null = null;
      let tierBasis = "";
      let sectorNames: string[] = [];
      const analysisHit = analysisRows[0];
      if (analysisHit) {
        const parsed = analysisPayload.safeParse(
          JSON.parse(analysisHit.payload),
        );
        if (parsed.success) {
          tier =
            parsed.data.valuationTier ??
            tierFromText(parsed.data.valuation) ??
            tierFromText(parsed.data.verdict);
          if (tier) tierSource = "analysis";
          tierBasis = parsed.data.valuationBasis;
          const sector = parsed.data.profile?.sector;
          if (sector) {
            sectorNames = [
              sector.industry,
              sector.sectorName,
              ...sector.concepts,
            ].filter((s) => s.trim().length > 0);
          }
        }
      }
      if (!tier && payload && ref.assetType !== "fund-etf") {
        tier = preliminaryTier(
          payload.valuation.item?.peTtm ?? null,
          payload.valuation.item?.peMrq ?? null,
          payload.valuation.item?.pbMrq ?? null,
          profitGrowthFromDetail(payload),
        );
        if (tier) {
          tierSource = "preliminary";
          tierBasis = `初步档位按 PE/PB 与盈利增速（PEG 校准）判断，PE(TTM) ${fmt2(payload.valuation.item?.peTtm ?? null)} 倍、PB ${fmt2(payload.valuation.item?.pbMrq ?? null)} 倍，缺板块对比，生成 Muse 分析后以分析档位为准。`;
        }
      }
      if (ref.assetType === "fund-etf") {
        tier = "不适用";
        tierSource = null;
      }
      const boardHit = boardRows[0];
      const board = boardHit
        ? {
            ...sectorBoardPayload.parse(JSON.parse(boardHit.payload)),
            fetchedAt: boardHit.fetchedAt.toISOString(),
          }
        : null;
      const cachedDetail: Detail | null =
        hit && payload
          ? {
              ...payload,
              fetchedAt: hit.fetchedAt.toISOString(),
              fromCache: true,
              recommendation: computeRecommendation(
                payload.technical,
                ref.assetType,
                { tier, tierSource, tierBasis, sectorNames, board },
              ),
            }
          : null;
      // Fresh only when the technical payload carries the turnover
      // rate (or a recorded attempt error) and the OBV/ATR reference
      // items: rows cached before those items existed serve stale
      // while one background refetch fills them in, instead of
      // hiding them for the whole cache window. A recorded technical
      // error counts as attempted so a failed fetch does not refetch
      // on every open.
      const turnoverAttempted =
        ref.assetType === "fund-etf" ||
        payload?.technical?.turnoverRate.todayPct != null ||
        payload?.technical?.turnoverRate.error != null;
      const obvAtrAttempted =
        payload?.technical?.obv.trend10d != null ||
        payload?.technical?.error != null;
      if (
        hit &&
        payload?.technical &&
        turnoverAttempted &&
        obvAtrAttempted &&
        !args.force &&
        Date.now() - hit.fetchedAt.getTime() < DETAIL_CACHE_MS
      ) {
        return {
          status: "done" as const,
          jobId: null,
          detail: cachedDetail,
          error: null,
        };
      }
      const job = await startJob(ctx, "detail", ref.thscode, (jobId) =>
        detailTaskMessage(jobId, ref),
      );
      return {
        status: job.status,
        jobId: job.id,
        detail: cachedDetail,
        error: job.error,
      };
    },
  }),

  getJob: defineAction({
    description: "Returns the status of a background fetch job.",
    request: z.object({ jobId: z.number().int().positive() }),
    response: z.object({
      jobId: z.number(),
      kind: z.string(),
      status: jobStatus,
      error: z.string().nullable(),
    }),
    async handler(ctx, args) {
      const db = ctx.db<typeof schema>();
      const rows = await db
        .select()
        .from(schema.fetchJobs)
        .where(eq(schema.fetchJobs.id, args.jobId))
        .limit(1);
      const job = rows[0];
      if (!job) {
        return {
          jobId: args.jobId,
          kind: "unknown",
          status: "failed" as const,
          error: "取数任务不存在，请重试。",
        };
      }
      if (
        job.status === "pending" &&
        Date.now() - job.createdAt.getTime() > JOB_STALE_MS
      ) {
        const error = "取数超时，任务没有回报，请点刷新重试。";
        await db
          .update(schema.fetchJobs)
          .set({ status: "failed", error, finishedAt: new Date() })
          .where(eq(schema.fetchJobs.id, job.id));
        return { jobId: job.id, kind: job.kind, status: "failed" as const, error };
      }
      return {
        jobId: job.id,
        kind: job.kind,
        status: job.status,
        error: job.error,
      };
    },
  }),

  toggleFavorite: defineAction({
    description: "Adds a stock to or removes it from the first watchlist （自选） group (legacy favorite toggle).",
    request: stockRef,
    response: z.object({ thscode: z.string(), isFavorite: z.boolean() }),
    async handler(ctx, args) {
      const db = ctx.db<typeof schema>();
      await ensureWatchlist(ctx);
      await touchStock(ctx, args, false);
      const groups = await db
        .select()
        .from(schema.watchlistGroups)
        .orderBy(schema.watchlistGroups.sort, schema.watchlistGroups.id)
        .limit(1);
      const first = groups[0];
      if (!first) return { thscode: args.thscode, isFavorite: false };
      const inGroup = await toggleMembership(ctx, first.id, args.thscode);
      return { thscode: args.thscode, isFavorite: inGroup };
    },
  }),

  refreshFavorites: defineAction({
    description:
      "Starts a background job refreshing watchlist （自选） stocks' latest price and change percent in one batched 同花顺 snapshot call when stale (or forced). Poll with getJob.",
    request: z.object({ force: z.boolean().default(false) }),
    response: z.object({
      status: jobStatus,
      jobId: z.number().nullable(),
      skipped: z.boolean(),
      error: z.string().nullable(),
    }),
    async handler(ctx, args) {
      const db = ctx.db<typeof schema>();
      await ensureWatchlist(ctx);
      const memberRows = await db.select().from(schema.watchlistMembers);
      const memberCodes = new Set(memberRows.map((m) => m.thscode));
      const favorites = (await db.select().from(schema.stocks)).filter((row) =>
        memberCodes.has(row.thscode),
      );
      return startPriceRefresh(
        ctx,
        favorites,
        args.force,
        "favorites",
        "saveFavoritePrices",
        "刷新自选股行情",
      );
    },
  }),

  toggleHolding: defineAction({
    description: "Adds a stock to or removes it from the user's holdings.",
    request: stockRef,
    response: z.object({ thscode: z.string(), isHolding: z.boolean() }),
    async handler(ctx, args) {
      const db = ctx.db<typeof schema>();
      await seedHoldingsOnce(ctx);
      await touchStock(ctx, args, false);
      const rows = await db
        .select()
        .from(schema.stocks)
        .where(eq(schema.stocks.thscode, args.thscode))
        .limit(1);
      const next = rows[0]?.isHolding === 1 ? 0 : 1;
      const holdings = await db
        .select()
        .from(schema.stocks)
        .where(eq(schema.stocks.isHolding, 1));
      const nextSort =
        holdings.reduce((max, h) => Math.max(max, h.holdingSort), 0) + 1;
      await db
        .update(schema.stocks)
        .set({ isHolding: next, ...(next === 1 ? { holdingSort: nextSort } : {}) })
        .where(eq(schema.stocks.thscode, args.thscode));
      return { thscode: args.thscode, isHolding: next === 1 };
    },
  }),

  refreshHoldings: defineAction({
    description:
      "Starts a background job refreshing holdings' latest price and change percent in batched 同花顺 snapshot calls (A-shares and ETFs separately) when stale (or forced). Poll with getJob.",
    request: z.object({ force: z.boolean().default(false) }),
    response: z.object({
      status: jobStatus,
      jobId: z.number().nullable(),
      skipped: z.boolean(),
      error: z.string().nullable(),
    }),
    async handler(ctx, args) {
      const db = ctx.db<typeof schema>();
      await seedHoldingsOnce(ctx);
      const holdings = await db
        .select()
        .from(schema.stocks)
        .where(eq(schema.stocks.isHolding, 1));
      return startPriceRefresh(
        ctx,
        holdings,
        args.force,
        "holdings",
        "saveHoldingPrices",
        "刷新持仓行情",
      );
    },
  }),

  refreshPrices: defineAction({
    description:
      "Starts one background job refreshing latest price, change percent and the batch valuation snapshot (for the list valuation tier badges) for holdings and watchlist stocks together in batched 同花顺 snapshot calls when stale (or forced). With sinaLive=true (page entry / after adding a stock, while Sina realtime quotes are the displayed prices) the job starts only when the valuation snapshot is stale — a stale 同花顺 fallback price alone no longer triggers it, so entering the page does not run a background refresh whose landing repaints the list. Reuses an already-running price job instead of spawning another. Poll with getJob.",
    request: z.object({
      force: z.boolean().default(false),
      sinaLive: z.boolean().default(false),
    }),
    response: z.object({
      status: jobStatus,
      jobId: z.number().nullable(),
      skipped: z.boolean(),
      error: z.string().nullable(),
    }),
    async handler(ctx, args) {
      const db = ctx.db<typeof schema>();
      await seedHoldingsOnce(ctx);
      await ensureWatchlist(ctx);
      const [memberRows, rows] = await Promise.all([
        db.select().from(schema.watchlistMembers),
        db.select().from(schema.stocks),
      ]);
      const memberCodes = new Set(memberRows.map((m) => m.thscode));
      const tracked = rows.filter(
        (row) => row.isHolding === 1 || memberCodes.has(row.thscode),
      );
      return startPriceRefresh(
        ctx,
        tracked,
        args.force,
        "favorites",
        "saveFavoritePrices",
        "刷新持仓与自选行情",
        // Sina live: displayed prices are already fresh; only a stale
        // valuation snapshot (tier badges) justifies the job.
        args.sinaLive && !args.force,
      );
    },
  }),

  getRealtimeQuotes: defineAction({
    description:
      "Fetches near-real-time prices for the given stocks from Sina's public quote endpoint in one batched request (price, change percent vs previous close, quote date/time). Used for the holdings/watchlist/recent list prices and the detail header, polled every few seconds during trading hours. On any failure returns an empty list with an error note so the client falls back to cached 同花顺 prices; analysis and valuation stay on 同花顺.",
    request: z.object({
      thscodes: z.array(z.string().regex(/^\d{6}\.(SH|SZ|BJ)$/)).max(80),
    }),
    response: z.object({
      quotes: z.array(realtimeQuote),
      fetchedAt: z.string(),
      error: z.string().nullable(),
    }),
    async handler(_ctx, args) {
      const { quotes, error } = await fetchSinaQuotes([
        ...new Set(args.thscodes),
      ]);
      return { quotes, fetchedAt: new Date().toISOString(), error };
    },
  }),

  getAnalysis: defineAction({
    description:
      "Returns the cached Muse analysis for one stock: concise six-module research under the china_stock_research framework （战略转型 / 业务拆解与订单质量 / 财务健康 / 行业竞争与护城河 / 风险预警与催化剂 / 估值策略， each module only its 1-3 key points, no uncertainty/open-question labels, company type judged first), plus major news, valuation tier with a fair-value PE/PB and price range, sector and peer comparison, shareholder count and main-business revenue mix. Generated by the background agent from real 同花顺 data plus cited public sources; valuation follows the calibrated standard (sector comps first, A-share PEG bands). Starts a generation job when missing, older than 12 hours, predating the profile fields, the current valuation standard or the six-module framework, or forced; poll with getJob.",
    request: stockRef.extend({ force: z.boolean().default(false) }),
    response: z.object({
      status: jobStatus,
      jobId: z.number().nullable(),
      analysis: analysisPayload
        .extend({ generatedAt: z.string() })
        .nullable(),
      error: z.string().nullable(),
    }),
    async handler(ctx, args) {
      const db = ctx.db<typeof schema>();
      const ref: StockRef = {
        thscode: args.thscode,
        ticker: args.ticker,
        name: args.name,
        exchange: args.exchange,
        assetType: args.assetType,
      };
      const [, rows] = await Promise.all([
        touchStock(ctx, ref, false),
        db
          .select()
          .from(schema.analyses)
          .where(eq(schema.analyses.thscode, ref.thscode))
          .limit(1),
      ]);
      const hit = rows[0];
      const cached = hit
        ? {
            ...analysisPayload.parse(JSON.parse(hit.payload)),
            generatedAt: hit.generatedAt.toISOString(),
          }
        : null;
      if (
        hit &&
        cached?.profile &&
        cached.valuationStandard >= VALUATION_STANDARD_VERSION &&
        cached.frameworkVersion >= ANALYSIS_FRAMEWORK_VERSION &&
        cached.research &&
        (ref.assetType === "fund-etf" || cached.research.modules.length >= 4) &&
        !args.force &&
        Date.now() - hit.generatedAt.getTime() < ANALYSIS_FRESH_MS
      ) {
        return { status: "done" as const, jobId: null, analysis: cached, error: null };
      }
      const job = await startJob(ctx, "analysis", ref.thscode, (jobId) =>
        analysisTaskMessage(jobId, ref),
      );
      return { status: job.status, jobId: job.id, analysis: cached, error: job.error };
    },
  }),

  generateBriefing: defineAction({
    description:
      "Starts a background job generating a pre-market briefing in three sections （市场研判 / 重要资讯 / 持仓动向， only holdings with important changes are named) from 同花顺 flash news, notices and quotes. Poll with getJob; the result appears via getBriefing (the briefing card's own query).",
    request: z.object({}),
    response: z.object({
      status: jobStatus,
      jobId: z.number().nullable(),
      error: z.string().nullable(),
    }),
    async handler(ctx) {
      const db = ctx.db<typeof schema>();
      await seedHoldingsOnce(ctx);
      const holdings = await db
        .select()
        .from(schema.stocks)
        .where(eq(schema.stocks.isHolding, 1));
      const refs: StockRef[] = holdings
        .sort((a, b) => a.holdingSort - b.holdingSort)
        .map((h) => ({
          thscode: h.thscode,
          ticker: h.ticker,
          name: h.name,
          exchange: h.exchange,
          assetType: h.assetType,
        }));
      const day = new Intl.DateTimeFormat("en-CA", {
        timeZone: "Asia/Shanghai",
      }).format(new Date());
      const job = await startJob(ctx, "briefing", day, (jobId) =>
        briefingTaskMessage(jobId, refs),
      );
      return { status: job.status, jobId: job.id, error: job.error };
    },
  }),

  getSectorBoards: defineAction({
    description:
      "Returns the sector board shown below the pre-market briefing: A股热门板块涨跌 from 同花顺 concept/industry index daily bars, and 美股板块涨跌 from Yahoo Finance sector/theme ETF proxies, each group labeled with its mode (intraday = today's session, 盘中·今日； close = last completed session, 上一交易日 / 隔夜）, trade date and source. Freshness is judged per market (A股 9:30-15:00 Asia/Shanghai, 美股 9:30-16:00 America/New_York, weekdays): during a market's session its group shows today's intraday moves with a 5-minute cache (A股 lunch reuses the morning snapshot); outside the session, once the cached group is the latest completed close it is served from cache with no new fetch — through the evening, weekend and next pre-open — until that market next opens or a newer close exists, and it is left out of fetch jobs the other market triggers (US intraday refreshes never spend 同花顺 quota on the closed A股 board). Only a market that needs it, or whose cached group is unusable, starts a background fetch job to poll with getJob, returning the stale snapshot meanwhile when one exists. force=true (the 刷新 button) refetches markets that are stale or still intraday, but a settled latest close is served from cache even on force: its numbers cannot change, and the fetch job plus its landing only flashed the page （热门板块刷新还是有问题， 2026-12-18 pass 6, same fix as the holdings 刷新行情 button).",
    request: z.object({ force: z.boolean().default(false) }),
    response: z.object({
      status: jobStatus,
      jobId: z.number().nullable(),
      board: sectorBoardPayload
        .extend({ fetchedAt: z.string() })
        .nullable(),
      error: z.string().nullable(),
    }),
    async handler(ctx, args) {
      const db = ctx.db<typeof schema>();
      const rows = await db
        .select()
        .from(schema.sectorBoards)
        .orderBy(desc(schema.sectorBoards.id))
        .limit(1);
      const hit = rows[0];
      const board = hit
        ? {
            ...sectorBoardPayload.parse(JSON.parse(hit.payload)),
            fetchedAt: hit.fetchedAt.toISOString(),
          }
        : null;
      // Per-market needs: only stale markets join the fetch job, so a
      // settled close is never refetched just because the other market
      // is intraday. A manual force adds markets still intraday (their
      // numbers can have moved inside the 5-minute cache) but never a
      // settled latest close — refetching it returns identical numbers
      // after a ~minute job whose landing repainted the whole section
      // （热门板块刷新还是有问题， pass 6). No cache yet fetches both.
      const needs =
        hit && board
          ? sectorFetchNeeds(board, hit.fetchedAt, new Date())
          : { aShare: true, us: true };
      if (args.force && board) {
        if (board.aShare.mode === "intraday") needs.aShare = true;
        if (board.us.mode === "intraday") needs.us = true;
      }
      if (!needs.aShare && !needs.us) {
        return { status: "done" as const, jobId: null, board, error: null };
      }
      const job = await startJob(ctx, "sectors", cstDateKey(new Date()), (jobId) =>
        sectorTaskMessage(jobId, needs),
      );
      return { status: job.status, jobId: job.id, board, error: job.error };
    },
  }),

  getNationalTeamEtf: defineAction({
    description:
      "Returns the 国家队资金 card data: daily ETF total shares for the six broad-base groups （沪深300/上证50/中证500/中证1000/创业板/科创50, 19 ETFs) summed from the SSE/SZSE public daily share disclosures, each group's daily total-share history (historyDates + historyShares, for the tabbed fluctuation charts; seeded once from the previous source's accumulated series, then appended from the exchanges each trading day), single-day and 20-trading-day estimated net subscription in 亿元 (per-ETF share change × close; null with the share change in 亿份 alongside when prices are unavailable), and the six-group sums, labeled with its data date (SSE STAT_DATE). Shares are all holders combined, not 国家队 holdings. Attempts are throttled to one per 2 hours on open (force=true refetches; a weekday-morning scheduled refresh keeps the series gap-free); on fetch failure or a mixed-date沪深 snapshot the last settled data is served with its date, or data=null when nothing is stored yet.",
    request: z.object({ force: z.boolean().default(false) }),
    response: z.object({
      data: nationalTeamPayload.extend({ fetchedAt: z.string() }).nullable(),
      error: z.string().nullable(),
    }),
    async handler(ctx, args) {
      const now = new Date();
      const nowIso = now.toISOString();
      let store = await readNationalTeamStore(ctx);
      const throttled =
        store !== null &&
        !args.force &&
        store.lastAttemptAt !== null &&
        now.getTime() - Date.parse(store.lastAttemptAt) <
          NATIONAL_TEAM_ATTEMPT_THROTTLE_MS;
      // One-time history seeding (legacy cache / series.json) until
      // it succeeds; after that the exchanges are the only source.
      if ((!store || !store.seeded) && !throttled) {
        const seed = await fetchNationalTeamSeed(ctx);
        if (seed) {
          const merged = store
            ? mergeSeedIntoStore(store, seed)
            : storeFromSeed(seed);
          if (merged) {
            store = merged;
            await writeNationalTeamStore(ctx, store);
          }
        }
      }
      const serve = (error: string | null) =>
        store
          ? {
              data: {
                ...nationalTeamPayloadFromStore(store),
                fetchedAt: store.settledAt ?? store.lastAttemptAt ?? nowIso,
              },
              error,
            }
          : { data: null, error };
      if (store && throttled) return serve(null);

      const { snapshot, error } = await fetchExchangeSnapshot();
      if (!snapshot) {
        if (store) {
          store = { ...store, lastAttemptAt: nowIso };
          await writeNationalTeamStore(ctx, store);
          // Background failures stay silent (the card shows its data
          // date); only a manual refresh reports the failure.
          return serve(
            args.force ? `更新失败，显示上次数据：${error ?? "未知错误"}` : null,
          );
        }
        return { data: null, error: error ?? "国家队资金数据取数失败" };
      }

      if (!store) {
        // Seeding unavailable and nothing stored: start accumulating
        // from the exchanges alone; seeding retries on later opens
        // and merges under these points.
        const groups: NationalTeamHistoryStore["groups"] = {};
        for (const group of NATIONAL_TEAM_GROUPS) {
          groups[group.name] = {
            shares: [snapshot.groupTotals[group.name] ?? null],
            flows: [null],
          };
        }
        store = {
          seeded: false,
          dates: [snapshot.dataDate],
          groups,
          snapshot: {
            date: snapshot.dataDate,
            sharesByCode: snapshot.sharesByCode,
            closeByCode: Object.fromEntries(
              NATIONAL_TEAM_ETFS.map((etf) => [etf.code, null]),
            ),
          },
          lastAttemptAt: nowIso,
          settledAt: nowIso,
        };
        await writeNationalTeamStore(ctx, store);
        return serve(null);
      }

      const tail = store.dates.length - 1;
      const tailDate = store.dates[tail] ?? "";
      const mixedNote = "沪深交易所数据日期不一致，显示上次数据";
      const refuseMixed = async () => {
        if (store) {
          store = { ...store, lastAttemptAt: nowIso };
          await writeNationalTeamStore(ctx, store);
        }
        return serve(args.force ? mixedNote : null);
      };

      if (snapshot.dataDate < tailDate) {
        // Source behind what is already stored: keep the newer data.
        return refuseMixed();
      }

      if (snapshot.dataDate === tailDate) {
        // Same share date as stored: settle only when the exchange
        // sums agree with the stored tail. A disagreement means one
        // exchange has already cleared the next trading day while
        // the other has not (the evening mixed-date window) —
        // overwriting the tail with that mix would corrupt the
        // series, so serve the stored data and retry later.
        const agrees = NATIONAL_TEAM_GROUPS.every((group) => {
          const stored = store?.groups[group.name]?.shares[tail];
          const fresh = snapshot.groupTotals[group.name];
          return (
            stored !== null &&
            stored !== undefined &&
            fresh !== undefined &&
            Math.abs(stored - fresh) <= 0.02
          );
        });
        if (!agrees) return refuseMixed();
        store = {
          ...store,
          snapshot: {
            date: snapshot.dataDate,
            sharesByCode: snapshot.sharesByCode,
            closeByCode:
              store.snapshot?.date === snapshot.dataDate
                ? store.snapshot.closeByCode
                : Object.fromEntries(
                    NATIONAL_TEAM_ETFS.map((etf) => [etf.code, null]),
                  ),
          },
          lastAttemptAt: nowIso,
          settledAt: nowIso,
        };
        await writeNationalTeamStore(ctx, store);
        return serve(null);
      }

      // New trading day. Refuse when SZSE is demonstrably behind:
      // its label predates the SSE date, or every SZ share is
      // byte-identical to the previous settled snapshot while SSE
      // advanced (SZSE has not cleared the new day yet; genuine
      // all-unchanged SZ shares do not happen).
      const szCodes = NATIONAL_TEAM_ETFS.filter(
        (etf) => etf.exchange === "SZ",
      ).map((etf) => etf.code);
      const prevSnapshot = store.snapshot;
      const szStale =
        (snapshot.szLabelDate !== null &&
          snapshot.szLabelDate < snapshot.dataDate) ||
        (prevSnapshot !== null &&
          prevSnapshot.date === tailDate &&
          szCodes.every(
            (code) =>
              prevSnapshot.sharesByCode[code] === snapshot.sharesByCode[code],
          ));
      if (szStale) return refuseMixed();

      // Day flows need the previous trading day's per-ETF snapshot
      // and this day's closes. A long calendar gap means trading
      // days were missed (the Δ would span several days), so the
      // flow stays null and the card shows the share change.
      const gapDays =
        (Date.parse(`${snapshot.dataDate}T00:00:00Z`) -
          Date.parse(`${tailDate}T00:00:00Z`)) /
        86400000;
      const canComputeFlow =
        prevSnapshot !== null &&
        prevSnapshot.date === tailDate &&
        Number.isFinite(gapDays) &&
        gapDays <= 12;
      const closes = canComputeFlow
        ? await fetchEtfCloses(snapshot.dataDate)
        : Object.fromEntries(
            NATIONAL_TEAM_ETFS.map((etf) => [etf.code, null]),
          );
      const groups: NationalTeamHistoryStore["groups"] = {};
      for (const group of NATIONAL_TEAM_GROUPS) {
        const series = store.groups[group.name] ?? { shares: [], flows: [] };
        let dayFlow: number | null = null;
        if (canComputeFlow && prevSnapshot) {
          let sum = 0;
          let complete = true;
          for (const etf of group.etfs) {
            const prevShares = prevSnapshot.sharesByCode[etf.code];
            const freshShares = snapshot.sharesByCode[etf.code];
            const close = closes[etf.code];
            if (
              prevShares === undefined ||
              freshShares === undefined ||
              close === null ||
              close === undefined
            ) {
              complete = false;
              break;
            }
            sum += (freshShares - prevShares) * close;
          }
          if (complete) dayFlow = round2(sum);
        }
        groups[group.name] = {
          shares: [...series.shares, snapshot.groupTotals[group.name] ?? null],
          flows: [...series.flows, dayFlow],
        };
      }
      store = {
        ...store,
        dates: [...store.dates, snapshot.dataDate],
        groups,
        snapshot: {
          date: snapshot.dataDate,
          sharesByCode: snapshot.sharesByCode,
          closeByCode: closes,
        },
        lastAttemptAt: nowIso,
        settledAt: nowIso,
      };
      await writeNationalTeamStore(ctx, store);
      return serve(null);
    },
  }),

  clearRecent: defineAction({
    description: "Clears recently viewed stocks that are not holdings or in a watchlist group.",
    request: z.object({}),
    response: z.object({ ok: z.boolean() }),
    async handler(ctx) {
      const db = ctx.db<typeof schema>();
      const memberCodes = new Set(
        (await db.select().from(schema.watchlistMembers)).map((m) => m.thscode),
      );
      const rows = await db.select().from(schema.stocks);
      for (const row of rows) {
        if (row.isHolding === 1 || memberCodes.has(row.thscode)) {
          await db
            .update(schema.stocks)
            .set({ lastViewedAt: null })
            .where(eq(schema.stocks.thscode, row.thscode));
        } else {
          await db
            .delete(schema.stocks)
            .where(eq(schema.stocks.thscode, row.thscode));
        }
      }
      return { ok: true };
    },
  }),

  // Client-initiated group/stock operations deliberately do NOT call
  // ctx.invalidateQueries: the client applies them optimistically and
  // keeps its current tab/scroll/open stock. Broadcasting an invalidation
  // made every open client refetch everything and visibly reset the page
  // back to the holdings tab. Only background saves invalidate, and
  // only their own small query (["list-prices"], ["briefing"],
  // ["group-briefing", id], ["sector-boards"]) — never ["home"], whose
  // landing repaints the whole page behind whatever changed.
  createGroup: defineAction({
    description: "Creates a new watchlist （自选） group with a custom name; it becomes a new tab on the home page.",
    request: z.object({ name: z.string().trim().min(1, "先给自选组起个名字。").max(20, "组名最多 20 个字。") }),
    response: z.object({ id: z.number(), name: z.string() }),
    async handler(ctx, args) {
      const db = ctx.db<typeof schema>();
      await ensureWatchlist(ctx);
      const name = args.name.trim();
      const existing = await db.select().from(schema.watchlistGroups);
      if (existing.some((g) => g.name === name)) {
        throw new Error(`已经有一个叫「${name}」的自选组了，换个名字试试。`);
      }
      const sort = existing.reduce((max, g) => Math.max(max, g.sort), 0) + 1;
      const [inserted] = await db
        .insert(schema.watchlistGroups)
        .values({ name, sort })
        .returning();
      if (!inserted) throw new Error("自选组创建失败，请重试。");
      return { id: inserted.id, name: inserted.name };
    },
  }),

  renameGroup: defineAction({
    description: "Renames a watchlist （自选） group.",
    request: z.object({
      groupId: z.number().int().positive(),
      name: z.string().trim().min(1, "组名不能为空。").max(20, "组名最多 20 个字。"),
    }),
    response: z.object({ id: z.number(), name: z.string() }),
    async handler(ctx, args) {
      const db = ctx.db<typeof schema>();
      const name = args.name.trim();
      const existing = await db.select().from(schema.watchlistGroups);
      if (!existing.some((g) => g.id === args.groupId)) {
        throw new Error("这个自选组不存在，可能已被删除。");
      }
      if (existing.some((g) => g.id !== args.groupId && g.name === name)) {
        throw new Error(`已经有一个叫「${name}」的自选组了，换个名字试试。`);
      }
      await db
        .update(schema.watchlistGroups)
        .set({ name })
        .where(eq(schema.watchlistGroups.id, args.groupId));
      return { id: args.groupId, name };
    },
  }),

  deleteGroup: defineAction({
    description: "Deletes a watchlist （自选） group with its memberships and group briefings. The stocks themselves and other groups are untouched.",
    request: z.object({ groupId: z.number().int().positive() }),
    response: z.object({ ok: z.boolean() }),
    async handler(ctx, args) {
      const db = ctx.db<typeof schema>();
      const memberCodes = (
        await db
          .select()
          .from(schema.watchlistMembers)
          .where(eq(schema.watchlistMembers.groupId, args.groupId))
      ).map((m) => m.thscode);
      await db
        .delete(schema.watchlistMembers)
        .where(eq(schema.watchlistMembers.groupId, args.groupId));
      await db
        .delete(schema.groupBriefings)
        .where(eq(schema.groupBriefings.groupId, args.groupId));
      await db
        .delete(schema.watchlistGroups)
        .where(eq(schema.watchlistGroups.id, args.groupId));
      for (const thscode of memberCodes) {
        await syncFavoriteFlag(ctx, thscode);
      }
      return { ok: true };
    },
  }),

  toggleGroupMember: defineAction({
    description: "Adds a stock to or removes it from one watchlist （自选） group.",
    request: stockRef.extend({ groupId: z.number().int().positive() }),
    response: z.object({ thscode: z.string(), groupId: z.number(), inGroup: z.boolean() }),
    async handler(ctx, args) {
      const db = ctx.db<typeof schema>();
      const groups = await db
        .select()
        .from(schema.watchlistGroups)
        .where(eq(schema.watchlistGroups.id, args.groupId))
        .limit(1);
      if (!groups[0]) throw new Error("这个自选组不存在，可能已被删除。");
      await touchStock(ctx, args, false);
      const inGroup = await toggleMembership(ctx, args.groupId, args.thscode);
      return { thscode: args.thscode, groupId: args.groupId, inGroup };
    },
  }),

  reorderGroups: defineAction({
    description:
      "Reorders the watchlist （自选） groups (tab order). groupIds must be a permutation of all existing group ids; the holdings tab is fixed first and not part of this order.",
    request: z.object({
      groupIds: z.array(z.number().int().positive()).max(50),
    }),
    response: z.object({ ok: z.boolean(), groupIds: z.array(z.number()) }),
    async handler(ctx, args) {
      const db = ctx.db<typeof schema>();
      const existing = await db.select().from(schema.watchlistGroups);
      const existingIds = new Set(existing.map((g) => g.id));
      const given = new Set(args.groupIds);
      if (
        given.size !== args.groupIds.length ||
        given.size !== existingIds.size ||
        ![...given].every((id) => existingIds.has(id))
      ) {
        throw new Error("分组排序与现有自选组对不上，请刷新后再试。");
      }
      for (const [index, groupId] of args.groupIds.entries()) {
        await db
          .update(schema.watchlistGroups)
          .set({ sort: index + 1 })
          .where(eq(schema.watchlistGroups.id, groupId));
      }
      return { ok: true, groupIds: args.groupIds };
    },
  }),

  reorderGroupMembers: defineAction({
    description:
      "Reorders the stocks inside one watchlist （自选） group. thscodes must be a permutation of that group's current member codes.",
    request: z.object({
      groupId: z.number().int().positive(),
      thscodes: z
        .array(z.string().regex(/^\d{6}\.(SH|SZ|BJ)$/))
        .max(200),
    }),
    response: z.object({ ok: z.boolean(), thscodes: z.array(z.string()) }),
    async handler(ctx, args) {
      const db = ctx.db<typeof schema>();
      const groups = await db
        .select()
        .from(schema.watchlistGroups)
        .where(eq(schema.watchlistGroups.id, args.groupId))
        .limit(1);
      if (!groups[0]) throw new Error("这个自选组不存在，可能已被删除。");
      const members = (await db.select().from(schema.watchlistMembers)).filter(
        (m) => m.groupId === args.groupId,
      );
      const memberCodes = new Set(members.map((m) => m.thscode));
      const given = new Set(args.thscodes);
      if (
        given.size !== args.thscodes.length ||
        given.size !== memberCodes.size ||
        ![...given].every((code) => memberCodes.has(code))
      ) {
        throw new Error("股票排序与组内现有股票对不上，请刷新后再试。");
      }
      for (const [index, thscode] of args.thscodes.entries()) {
        await db
          .update(schema.watchlistMembers)
          .set({ sort: index + 1 })
          .where(
            and(
              eq(schema.watchlistMembers.groupId, args.groupId),
              eq(schema.watchlistMembers.thscode, thscode),
            ),
          );
      }
      return { ok: true, thscodes: args.thscodes };
    },
  }),

  generateGroupBriefing: defineAction({
    description:
      "Starts a background job generating a briefing scoped to one watchlist （自选） group in three sections （市场研判 / 重要资讯 / 组内动向， only stocks with important changes are named) from 同花顺 flash news, notices and quotes. Poll with getJob; the result appears via getGroupBriefing (the group briefing card's own query).",
    request: z.object({ groupId: z.number().int().positive() }),
    response: z.object({
      status: jobStatus,
      jobId: z.number().nullable(),
      error: z.string().nullable(),
    }),
    async handler(ctx, args) {
      const db = ctx.db<typeof schema>();
      const groups = await db
        .select()
        .from(schema.watchlistGroups)
        .where(eq(schema.watchlistGroups.id, args.groupId))
        .limit(1);
      const group = groups[0];
      if (!group) {
        return { status: "failed" as const, jobId: null, error: "这个自选组不存在，可能已被删除。" };
      }
      const memberRows = (await db.select().from(schema.watchlistMembers))
        .filter((m) => m.groupId === args.groupId)
        .sort((a, b) => a.sort - b.sort);
      if (memberRows.length === 0) {
        return {
          status: "failed" as const,
          jobId: null,
          error: `「${group.name}」里还没有股票，先搜索添加几只再生成简报。`,
        };
      }
      const stockRows = await db.select().from(schema.stocks);
      const byCode = new Map(stockRows.map((r) => [r.thscode, r]));
      const refs: StockRef[] = memberRows
        .map((m) => byCode.get(m.thscode))
        .filter((r): r is NonNullable<typeof r> => Boolean(r))
        .map((r) => ({
          thscode: r.thscode,
          ticker: r.ticker,
          name: r.name,
          exchange: r.exchange,
          assetType: r.assetType,
        }));
      const job = await startJob(ctx, "group-briefing", String(args.groupId), (jobId) =>
        briefingTaskMessage(jobId, refs, { groupId: group.id, groupName: group.name }),
      );
      return { status: job.status, jobId: job.id, error: job.error };
    },
  }),

  // ---- save actions, called by the background agent with the real payload ----

  saveSearchResults: defineAction({
    description:
      "Saves 同花顺 ticker search results fetched by the background agent (payloadFile is base64 JSON via $file).",
    request: z.object({
      jobId: z.number().int().positive(),
      payloadFile: z.string().min(1),
    }),
    response: z.object({ ok: z.boolean(), count: z.number() }),
    async handler(ctx, args) {
      const db = ctx.db<typeof schema>();
      const job = await requireJob(ctx, args.jobId, "search");
      const payload = z
        .object({
          error: z.string().nullable().optional(),
          items: z.array(searchItem).optional(),
        })
        .parse(decodePayload(args.payloadFile));
      if (payload.error || !payload.items) {
        await finishJob(ctx, job.id, payload.error ?? "搜索未返回结果");
        return { ok: false, count: 0 };
      }
      const now = new Date();
      await db
        .insert(schema.searchCache)
        .values({
          query: job.jobKey,
          payload: JSON.stringify(payload.items),
          fetchedAt: now,
        })
        .onConflictDoUpdate({
          target: schema.searchCache.query,
          set: { payload: JSON.stringify(payload.items), fetchedAt: now },
        });
      await finishJob(ctx, job.id, null);
      return { ok: true, count: payload.items.length };
    },
  }),

  saveStockDetail: defineAction({
    description:
      "Saves the 同花顺 stock detail payload fetched by the background agent (payloadFile is base64 JSON via $file).",
    request: z.object({
      jobId: z.number().int().positive(),
      payloadFile: z.string().min(1),
    }),
    response: z.object({ ok: z.boolean() }),
    async handler(ctx, args) {
      const db = ctx.db<typeof schema>();
      const job = await requireJob(ctx, args.jobId, "detail");
      const payload = detailPayload.parse(decodePayload(args.payloadFile));
      const allFailed =
        payload.snapshot.error &&
        payload.history.error &&
        payload.valuation.error &&
        payload.financial.error;
      if (allFailed) {
        await finishJob(
          ctx,
          job.id,
          payload.snapshot.error ?? "同花顺接口全部取数失败",
        );
        return { ok: false };
      }
      const now = new Date();
      await db
        .insert(schema.detailCache)
        .values({
          thscode: payload.thscode,
          payload: JSON.stringify(payload),
          fetchedAt: now,
        })
        .onConflictDoUpdate({
          target: schema.detailCache.thscode,
          set: { payload: JSON.stringify(payload), fetchedAt: now },
        });
      // Keep the list-badge inputs current too: valuation snapshot and
      // the latest profit growth from the financial indicators, so the
      // preliminary list tier matches the detail page's.
      let profitGrowth: number | null = null;
      for (const ability of payload.financial.abilities) {
        for (const indicator of ability.indicators) {
          if (
            (indicator.indexId ===
              "calculate_parent_holder_net_profit_yoy_growth_ratio" ||
              indicator.indexId === "net_profit_yoy_growth_ratio") &&
            indicator.value !== null
          ) {
            const value = Number.parseFloat(indicator.value);
            if (Number.isFinite(value)) profitGrowth = value;
          }
        }
      }
      const stockUpdate: Partial<typeof schema.stocks.$inferInsert> = {};
      if (payload.snapshot.item) {
        stockUpdate.favLastPrice = payload.snapshot.item.lastPrice;
        stockUpdate.favChangePct =
          payload.snapshot.item.priceChangeRatioPct;
        stockUpdate.favUpdatedAt = now;
      }
      if (payload.valuation.item) {
        stockUpdate.valPeTtm = payload.valuation.item.peTtm;
        stockUpdate.valPeMrq = payload.valuation.item.peMrq;
        stockUpdate.valPbMrq = payload.valuation.item.pbMrq;
        stockUpdate.valUpdatedAt = now;
      }
      if (profitGrowth !== null) {
        stockUpdate.valProfitGrowth = profitGrowth;
      }
      if (Object.keys(stockUpdate).length > 0) {
        await db
          .update(schema.stocks)
          .set(stockUpdate)
          .where(eq(schema.stocks.thscode, payload.thscode));
        // Fallback price / badge inputs moved: refresh only the
        // per-code list stores, never the home payload (pass 9).
        ctx.invalidateQueries(["list-prices"]);
      }
      await finishJob(ctx, job.id, null);
      return { ok: true };
    },
  }),

  saveFavoritePrices: defineAction({
    description:
      "Saves favorite stocks' latest prices fetched by the background agent (payloadFile is base64 JSON via $file).",
    request: z.object({
      jobId: z.number().int().positive(),
      payloadFile: z.string().min(1),
    }),
    response: z.object({ ok: z.boolean(), updated: z.number() }),
    async handler(ctx, args) {
      return savePrices(ctx, args.jobId, "favorites", args.payloadFile);
    },
  }),

  saveHoldingPrices: defineAction({
    description:
      "Saves holdings' latest prices fetched by the background agent (payloadFile is base64 JSON via $file).",
    request: z.object({
      jobId: z.number().int().positive(),
      payloadFile: z.string().min(1),
    }),
    response: z.object({ ok: z.boolean(), updated: z.number() }),
    async handler(ctx, args) {
      return savePrices(ctx, args.jobId, "holdings", args.payloadFile);
    },
  }),

  saveAnalysis: defineAction({
    description:
      "Saves the Muse stock analysis written by the background agent from real 同花顺 data (payloadFile is base64 JSON via $file).",
    request: z.object({
      jobId: z.number().int().positive(),
      payloadFile: z.string().min(1),
    }),
    response: z.object({ ok: z.boolean() }),
    async handler(ctx, args) {
      const db = ctx.db<typeof schema>();
      const job = await requireJob(ctx, args.jobId, "analysis");
      const raw = decodePayload(args.payloadFile) as { error?: string };
      if (raw && typeof raw === "object" && raw.error) {
        await finishJob(ctx, job.id, raw.error);
        return { ok: false };
      }
      const parsed = analysisPayload.parse(raw);
      // Stamp the methodology versions server-side: the generation task
      // always runs under the current standards, and a forgotten field
      // must not make every open regenerate forever. The framework stamp
      // requires the research block to actually be present, so an agent
      // that skipped the six modules gets regenerated on next open
      // instead of being served as current.
      // Concise-edition guard (v3): never store open questions, cap each
      // module at 3 facts and risks at 3, whatever the agent wrote.
      const research = parsed.research
        ? {
            ...parsed.research,
            modules: parsed.research.modules.map((m) => ({
              ...m,
              facts: m.facts.slice(0, 3),
              openQuestions: [],
            })),
          }
        : null;
      const payload = {
        ...parsed,
        research,
        risks: parsed.risks.slice(0, 3),
        valuationStandard: VALUATION_STANDARD_VERSION,
        frameworkVersion: research
          ? ANALYSIS_FRAMEWORK_VERSION
          : parsed.frameworkVersion,
      };
      const now = new Date();
      await db
        .insert(schema.analyses)
        .values({
          thscode: payload.thscode,
          payload: JSON.stringify(payload),
          generatedAt: now,
        })
        .onConflictDoUpdate({
          target: schema.analyses.thscode,
          set: { payload: JSON.stringify(payload), generatedAt: now },
        });
      // The list tier badge now reads this analysis: refresh only
      // the per-code badge store, never the home payload (pass 9).
      ctx.invalidateQueries(["list-prices"]);
      await finishJob(ctx, job.id, null);
      return { ok: true };
    },
  }),

  saveBriefing: defineAction({
    description:
      "Writes a pre-market briefing into the space. The scheduled chat task calls this directly with title/summary/body after sending the user the briefing; the in-space generation job passes its jobId too.",
    request: z.object({
      jobId: z.number().int().positive().nullable().default(null),
      title: z.string().trim().min(1).max(120),
      summary: z.string().trim().min(1).max(1000),
      body: z.string().trim().min(1).max(12000),
      source: z.string().max(32).default("manual"),
    }),
    response: z.object({ ok: z.boolean(), id: z.number() }),
    async handler(ctx, args) {
      const db = ctx.db<typeof schema>();
      if (args.jobId) await requireJob(ctx, args.jobId, "briefing");
      const [inserted] = await db
        .insert(schema.briefings)
        .values({
          title: args.title,
          summary: args.summary,
          body: args.body,
          source: args.source,
          generatedAt: new Date(),
        })
        .returning();
      if (args.jobId) await finishJob(ctx, args.jobId, null);
      // Only the briefing card's own query (pass 8): invalidating
      // ["home"] re-rendered the whole App tree on every landing.
      ctx.invalidateQueries(["briefing"]);
      return { ok: true, id: inserted?.id ?? 0 };
    },
  }),
  saveGroupBriefing: defineAction({
    description:
      "Writes a watchlist-group briefing generated by the background agent into the space (jobId and groupId from the generation task).",
    request: z.object({
      jobId: z.number().int().positive(),
      groupId: z.number().int().positive(),
      title: z.string().trim().min(1).max(120),
      summary: z.string().trim().min(1).max(1000),
      body: z.string().trim().min(1).max(12000),
    }),
    response: z.object({ ok: z.boolean(), id: z.number() }),
    async handler(ctx, args) {
      const db = ctx.db<typeof schema>();
      const job = await requireJob(ctx, args.jobId, "group-briefing");
      if (job.jobKey !== String(args.groupId)) {
        throw new Error("简报任务与自选组不匹配");
      }
      const [inserted] = await db
        .insert(schema.groupBriefings)
        .values({
          groupId: args.groupId,
          title: args.title,
          summary: args.summary,
          body: args.body,
          generatedAt: new Date(),
        })
        .returning();
      await finishJob(ctx, job.id, null);
      // Only this group's briefing query (pass 8, same as saveBriefing).
      ctx.invalidateQueries(["group-briefing", args.groupId]);
      return { ok: true, id: inserted?.id ?? 0 };
    },
  }),

  saveSectorBoards: defineAction({
    description:
      "Saves the sector board groups fetched by the background agent (A股热门板块涨跌 from 同花顺, 美股板块涨跌 from Yahoo Finance ETF proxies; each group carries mode intraday during its market's session — today's moves — or close for the last completed session). The payload may contain only the market(s) that needed a fetch; the other group is kept from the cached snapshot. payloadFile is base64 JSON via $file.",
    request: z.object({
      jobId: z.number().int().positive(),
      payloadFile: z.string().min(1),
    }),
    response: z.object({ ok: z.boolean() }),
    async handler(ctx, args) {
      const db = ctx.db<typeof schema>();
      const job = await requireJob(ctx, args.jobId, "sectors");
      const raw = decodePayload(args.payloadFile) as { error?: string };
      if (raw && typeof raw === "object" && raw.error) {
        await finishJob(ctx, job.id, raw.error);
        return { ok: false };
      }
      const fetched = z
        .object({
          aShare: sectorGroup.optional(),
          us: sectorGroup.optional(),
        })
        .parse(raw);
      const rows = await db
        .select()
        .from(schema.sectorBoards)
        .orderBy(desc(schema.sectorBoards.id))
        .limit(1);
      const previous = rows[0]
        ? sectorBoardPayload.parse(JSON.parse(rows[0].payload))
        : null;
      const now = new Date();
      const nowIso = now.toISOString();
      // Merge per group: a fetched group with data replaces the cached
      // one (stamping its data + attempt times); a fetched group with
      // no data keeps the cached group and only stamps the attempt, so
      // old tiles stay visible and the retry windows can prevent a
      // fetch loop without the failure proving a holiday. A group that
      // was not fetched is kept exactly as cached.
      let anyData = false;
      let firstError: string | null = null;
      const mergeGroup = (
        next: z.infer<typeof sectorGroup> | undefined,
        cached: z.infer<typeof sectorGroup> | undefined,
        placeholder: z.infer<typeof sectorGroup>,
      ): z.infer<typeof sectorGroup> => {
        if (!next) return cached ?? placeholder;
        if (next.error && !firstError) firstError = next.error;
        if (next.items.some((i) => i.changePct !== null)) {
          anyData = true;
          return { ...next, fetchedAt: nowIso, attemptedAt: nowIso };
        }
        if (cached) return { ...cached, attemptedAt: nowIso };
        return { ...next, fetchedAt: nowIso, attemptedAt: nowIso };
      };
      const payload: SectorBoardData = {
        aShare: mergeGroup(fetched.aShare, previous?.aShare, {
          mode: "close",
          tradeDate: null,
          source: "同花顺金融数据 API（概念/行业指数日线）",
          error: "A股板块数据尚未取到。",
          items: A_SHARE_SECTORS.map((s) => ({ ...s, changePct: null })),
          fetchedAt: null,
          attemptedAt: null,
        }),
        us: mergeGroup(fetched.us, previous?.us, {
          mode: "close",
          tradeDate: null,
          source: "Yahoo Finance 公开行情（主题/板块 ETF 代理）",
          error: "美股板块数据尚未取到。",
          items: US_SECTORS.map((s) => ({ ...s, changePct: null })),
          fetchedAt: null,
          attemptedAt: null,
        }),
      };
      if (!anyData && !previous) {
        // Nothing cached and nothing fetched: keep the empty state
        // rather than storing an empty board.
        await finishJob(ctx, job.id, firstError ?? "板块数据未返回结果");
        return { ok: false };
      }
      await db.insert(schema.sectorBoards).values({
        payload: JSON.stringify(payload),
        fetchedAt: now,
      });
      // Broadcast even on a failed attempt: the attemptedAt stamps make
      // the recheck serve cache through the retry window instead of
      // immediately starting another job.
      ctx.invalidateQueries(["sector-boards"]);
      if (!anyData) {
        await finishJob(ctx, job.id, firstError ?? "板块数据未返回结果");
        return { ok: false };
      }
      await finishJob(ctx, job.id, null);
      return { ok: true };
    },
  }),
} satisfies ActionsModule;

// Shared price-refresh starter. Skips when every price is fresh, and
// reuses an already-running price job rather than spawning a second
// background agent for overlapping stocks (holdings and watchlist share
// the same price columns, so either job's save updates both).
async function startPriceRefresh(
  ctx: Ctx,
  rows: {
    thscode: string;
    assetType: string;
    favUpdatedAt: Date | null;
    valUpdatedAt: Date | null;
  }[],
  force: boolean,
  kind: "favorites" | "holdings",
  saveAction: string,
  what: string,
  // Page entry with Sina live (pass 9): the displayed prices come
  // from Sina, so a stale 同花顺 fallback alone must not start the
  // job — its landing a minute after opening read as the page
  // refreshing itself. Only a stale/missing valuation snapshot
  // (the tier badges, which Sina cannot supply) still triggers it.
  valuationOnly = false,
): Promise<{
  status: "pending" | "done" | "failed";
  jobId: number | null;
  skipped: boolean;
  error: string | null;
}> {
  if (rows.length === 0) {
    return { status: "done", jobId: null, skipped: true, error: null };
  }
  const allFresh = rows.every(
    (row) =>
      // In valuationOnly mode the fallback price age is ignored:
      // Sina is what the list displays.
      (valuationOnly ||
        (row.favUpdatedAt &&
          Date.now() - row.favUpdatedAt.getTime() < FAVORITE_FRESH_MS)) &&
      // The valuation snapshot rides this job; a missing/stale one
      // (e.g. first open after the tier badges shipped) also refreshes.
      (row.assetType === "fund-etf" ||
        (row.valUpdatedAt &&
          Date.now() - row.valUpdatedAt.getTime() < VALUATION_FRESH_MS)),
  );
  if (allFresh && !force) {
    return { status: "done", jobId: null, skipped: true, error: null };
  }
  const db = ctx.db<typeof schema>();
  const pending = await db
    .select()
    .from(schema.fetchJobs)
    .where(
      and(
        inArray(schema.fetchJobs.kind, ["favorites", "holdings"]),
        eq(schema.fetchJobs.status, "pending"),
      ),
    )
    .orderBy(desc(schema.fetchJobs.id))
    .limit(1);
  const running = pending[0];
  if (running && Date.now() - running.createdAt.getTime() < JOB_STALE_MS) {
    return { status: "pending", jobId: running.id, skipped: false, error: null };
  }
  const items = rows.map((row) => ({
    thscode: row.thscode,
    assetType: row.assetType,
  }));
  const job = await startJob(
    ctx,
    kind,
    items.map((i) => i.thscode).join(","),
    (jobId) => pricesTaskMessage(jobId, items, saveAction, what),
  );
  return { status: job.status, jobId: job.id, skipped: false, error: job.error };
}

async function savePrices(
  ctx: Ctx,
  jobId: number,
  kind: "favorites" | "holdings",
  payloadFile: string,
): Promise<{ ok: boolean; updated: number }> {
  const db = ctx.db<typeof schema>();
  const job = await requireJob(ctx, jobId, kind);
  const payload = z
    .object({
      error: z.string().nullable().optional(),
      // False when the batched valuation call itself failed: keep the
      // previously stored PE/PB instead of blanking the tier badges.
      valuationOk: z.boolean().optional().default(false),
      items: z
        .array(
          z.object({
            thscode: z.string(),
            lastPrice: num,
            changePct: num,
            // Batch valuation snapshot riding the same job; absent on
            // payloads from older task scripts.
            peTtm: num.optional().default(null),
            peMrq: num.optional().default(null),
            pbMrq: num.optional().default(null),
          }),
        )
        .optional(),
    })
    .parse(decodePayload(payloadFile));
  if (payload.error || !payload.items) {
    await finishJob(ctx, job.id, payload.error ?? "行情未返回结果");
    return { ok: false, updated: 0 };
  }
  const now = new Date();
  for (const item of payload.items) {
    await db
      .update(schema.stocks)
      .set({
        favLastPrice: item.lastPrice,
        favChangePct: item.changePct,
        favUpdatedAt: now,
        ...(payload.valuationOk
          ? {
              valPeTtm: item.peTtm,
              valPeMrq: item.peMrq,
              valPbMrq: item.pbMrq,
              // Stamped even when the valuation call returned nothing
              // for this stock, so a missing PE does not retrigger a
              // refresh on every open.
              valUpdatedAt: now,
            }
          : {}),
      })
      .where(eq(schema.stocks.thscode, item.thscode));
  }
  await finishJob(ctx, job.id, null);
  // Only the list-prices query (pass 9): invalidating ["home"] here
  // re-read the whole home payload on every price landing — on page
  // entry that was the auto-refresh finishing ~a minute after opening
  // and repainting the page behind the holdings list. The client
  // writes fallback prices + tier badges into per-code stores, so
  // only moved cells/badges repaint.
  ctx.invalidateQueries(["list-prices"]);
  return { ok: true, updated: payload.items.length };
}

async function seedHoldingsOnce(ctx: Ctx) {
  const db = ctx.db<typeof schema>();
  const rows = await db
    .select()
    .from(schema.meta)
    .where(eq(schema.meta.key, "holdings_seeded"))
    .limit(1);
  if (rows[0]) return;
  const now = new Date();
  for (const [index, ref] of INITIAL_HOLDINGS.entries()) {
    await db
      .insert(schema.stocks)
      .values({
        thscode: ref.thscode,
        ticker: ref.ticker,
        name: ref.name,
        exchange: ref.exchange,
        assetType: ref.assetType,
        isFavorite: 0,
        isHolding: 1,
        holdingSort: index + 1,
        createdAt: now,
      })
      .onConflictDoUpdate({
        target: schema.stocks.thscode,
        set: {
          name: ref.name,
          assetType: ref.assetType,
          isHolding: 1,
          holdingSort: index + 1,
        },
      });
  }
  await db
    .insert(schema.meta)
    .values({ key: "holdings_seeded", value: now.toISOString() })
    .onConflictDoNothing();
}

// One-time migration: legacy favorites （收藏） move into a default watchlist
// group named 我的自选 so nothing is lost in the rename to 自选.
async function ensureWatchlist(ctx: Ctx) {
  const db = ctx.db<typeof schema>();
  const rows = await db
    .select()
    .from(schema.meta)
    .where(eq(schema.meta.key, "watchlist_seeded"))
    .limit(1);
  if (rows[0]) return;
  const now = new Date();
  const [group] = await db
    .insert(schema.watchlistGroups)
    .values({ name: "我的自选", sort: 1, createdAt: now })
    .returning();
  if (group) {
    const favorites = (await db.select().from(schema.stocks))
      .filter((row) => row.isFavorite === 1)
      .sort(
        (a, b) =>
          (b.lastViewedAt?.getTime() ?? 0) - (a.lastViewedAt?.getTime() ?? 0),
      );
    for (const [index, row] of favorites.entries()) {
      await db
        .insert(schema.watchlistMembers)
        .values({
          groupId: group.id,
          thscode: row.thscode,
          sort: index + 1,
          createdAt: now,
        })
        .onConflictDoNothing();
    }
  }
  await db
    .insert(schema.meta)
    .values({ key: "watchlist_seeded", value: now.toISOString() })
    .onConflictDoNothing();
}

async function toggleMembership(
  ctx: Ctx,
  groupId: number,
  thscode: string,
): Promise<boolean> {
  const db = ctx.db<typeof schema>();
  const existing = await db
    .select()
    .from(schema.watchlistMembers)
    .where(
      and(
        eq(schema.watchlistMembers.groupId, groupId),
        eq(schema.watchlistMembers.thscode, thscode),
      ),
    )
    .limit(1);
  let inGroup: boolean;
  if (existing[0]) {
    await db
      .delete(schema.watchlistMembers)
      .where(
        and(
          eq(schema.watchlistMembers.groupId, groupId),
          eq(schema.watchlistMembers.thscode, thscode),
        ),
      );
    inGroup = false;
  } else {
    const members = (await db.select().from(schema.watchlistMembers)).filter(
      (m) => m.groupId === groupId,
    );
    const sort = members.reduce((max, m) => Math.max(max, m.sort), 0) + 1;
    await db
      .insert(schema.watchlistMembers)
      .values({ groupId, thscode, sort })
      .onConflictDoNothing();
    inGroup = true;
  }
  await syncFavoriteFlag(ctx, thscode);
  return inGroup;
}

// stocks.is_favorite mirrors "in at least one watchlist group" for any
// legacy reader; the groups tables are the source of truth. Only the one
// affected stock is checked — scanning every stock/member on each toggle
// made adding a watchlist stock needlessly slow.
async function syncFavoriteFlag(ctx: Ctx, thscode: string) {
  const db = ctx.db<typeof schema>();
  const memberships = await db
    .select()
    .from(schema.watchlistMembers)
    .where(eq(schema.watchlistMembers.thscode, thscode))
    .limit(1);
  await db
    .update(schema.stocks)
    .set({ isFavorite: memberships[0] ? 1 : 0 })
    .where(eq(schema.stocks.thscode, thscode));
}

// ---- jobs ----

type JobKind = "search" | "detail" | "favorites" | "holdings" | "analysis" | "briefing" | "group-briefing" | "sectors";
const SAVE_ACTION: Record<JobKind, string> = {
  search: "saveSearchResults",
  detail: "saveStockDetail",
  favorites: "saveFavoritePrices",
  holdings: "saveHoldingPrices",
  analysis: "saveAnalysis",
  briefing: "saveBriefing",
  "group-briefing": "saveGroupBriefing",
  sectors: "saveSectorBoards",
};

async function startJob(
  ctx: Ctx,
  kind: JobKind,
  key: string,
  message: (jobId: number) => string,
): Promise<{ id: number; status: "pending" | "failed"; error: string | null }> {
  const db = ctx.db<typeof schema>();
  const existing = await db
    .select()
    .from(schema.fetchJobs)
    .where(
      and(
        eq(schema.fetchJobs.kind, kind),
        eq(schema.fetchJobs.jobKey, key),
        eq(schema.fetchJobs.status, "pending"),
      ),
    )
    .orderBy(desc(schema.fetchJobs.id))
    .limit(1);
  const pending = existing[0];
  if (pending && Date.now() - pending.createdAt.getTime() < JOB_STALE_MS) {
    return { id: pending.id, status: "pending", error: null };
  }
  const [inserted] = await db
    .insert(schema.fetchJobs)
    .values({ kind, jobKey: key, status: "pending" })
    .returning();
  if (!inserted) throw new Error("取数任务创建失败，请重试。");
  const result = await ctx.agent.spawnTask(message(inserted.id), {
    expectsAction: SAVE_ACTION[kind],
    dedupeKey: `ge-gu-${kind}-${inserted.id}`,
  });
  if (!result.ok) {
    const error = "取数任务没能启动，请稍后再试。";
    await finishJob(ctx, inserted.id, error);
    return { id: inserted.id, status: "failed", error };
  }
  return { id: inserted.id, status: "pending", error: null };
}

async function requireJob(ctx: Ctx, jobId: number, kind: JobKind) {
  const db = ctx.db<typeof schema>();
  const rows = await db
    .select()
    .from(schema.fetchJobs)
    .where(eq(schema.fetchJobs.id, jobId))
    .limit(1);
  const job = rows[0];
  if (!job || job.kind !== kind) {
    throw new Error(`取数任务 ${jobId} 不存在或类型不匹配`);
  }
  return job;
}

async function finishJob(ctx: Ctx, jobId: number, error: string | null) {
  const db = ctx.db<typeof schema>();
  await db
    .update(schema.fetchJobs)
    .set({
      status: error ? "failed" : "done",
      error,
      finishedAt: new Date(),
    })
    .where(eq(schema.fetchJobs.id, jobId));
}

function decodePayload(payloadFile: string): unknown {
  const text = Buffer.from(payloadFile, "base64").toString("utf-8");
  return JSON.parse(text);
}

async function touchStock(ctx: Ctx, ref: StockRef, viewed: boolean) {
  const db = ctx.db<typeof schema>();
  const now = new Date();
  await db
    .insert(schema.stocks)
    .values({
      thscode: ref.thscode,
      ticker: ref.ticker,
      name: ref.name,
      exchange: ref.exchange,
      assetType: ref.assetType,
      isFavorite: 0,
      lastViewedAt: viewed ? now : null,
      createdAt: now,
    })
    .onConflictDoUpdate({
      target: schema.stocks.thscode,
      set: {
        ticker: ref.ticker,
        name: ref.name,
        exchange: ref.exchange,
        assetType: ref.assetType,
        ...(viewed ? { lastViewedAt: now } : {}),
      },
    });
}

// ---- agent task messages: a complete script, run verbatim ----

function taskPreamble(jobId: number, saveAction: string, what: string): string {
  return [
    `你是「炒股小助手」空间（slug: ge-gu-cha-xun）的取数任务，jobId=${jobId}。任务：${what}。`,
    "",
    "严格按下面步骤做，不要做其他事，不要查别的股票，不要编造或修改任何数字，null 原样保留：",
    `1. 把下面整段 Python 脚本原样写入 /tmp/ge-gu-job-${jobId}.py（不要改动脚本内容）。`,
    `2. 运行：python3 /tmp/ge-gu-job-${jobId}.py`,
    `3. 脚本会把结果 JSON 写到 /tmp/ge-gu-job-${jobId}.json。运行成功后，调用空间 ge-gu-cha-xun 的 ${saveAction} 动作，参数为 {"jobId": ${jobId}, "payloadFile": {"$file": "/tmp/ge-gu-job-${jobId}.json"}}。`,
    "4. 如果脚本运行失败（非零退出），把 stderr 的关键信息作为 error 写进同一个 JSON 文件（格式 {\"error\": \"...\"}，detail 任务则各板块（snapshot/history/valuation/financial/technical）的 error 都填这个信息、其余字段填空），然后照常调用保存动作，不要重试超过一次。",
    "5. 保存动作调用完就结束，不要在聊天里汇报行情内容。",
    "",
    "脚本如下：",
    "```python",
  ].join("\n");
}

const PY_COMMON = `
import json, subprocess, sys

HELPER = "/home/hatch/workspace/custom-connectors/custom.tonghuashun-finance-3/bin/hithink.py"
OUT = sys.argv[0].replace(".py", ".json")

def call(path):
    out = subprocess.run(["python3", HELPER, path], capture_output=True, text=True, timeout=60)
    if out.returncode != 0:
        raise RuntimeError("helper 退出码 %s: %s" % (out.returncode, out.stderr.strip()[-300:]))
    env = json.loads(out.stdout)
    if env.get("code") != 0:
        raise RuntimeError("同花顺接口返回 code %s：%s" % (env.get("code"), env.get("message")))
    return env.get("data") or {}

def section(fn, empty):
    try:
        value = fn()
        value["error"] = None
        return value
    except Exception as e:
        result = dict(empty)
        result["error"] = str(e)
        return result

# Every call() is a helper subprocess + network round trip, so sections
# that do not depend on each other run concurrently instead of serially
# (user feedback 2026-12-15: 获取数据等待很长）. Cap workers so a burst
# does not hammer the API.
def parallel(tasks):
    from concurrent.futures import ThreadPoolExecutor
    if not tasks:
        return {}
    with ThreadPoolExecutor(max_workers=min(len(tasks), 8)) as ex:
        futures = {name: ex.submit(fn) for name, fn in tasks.items()}
        return {name: f.result() for name, f in futures.items()}

def parallel_grab(result, tasks):
    from concurrent.futures import ThreadPoolExecutor
    def run(item):
        name, fn = item
        try:
            return name, fn(), None
        except Exception as e:
            return name, None, str(e)
    if not tasks:
        return
    with ThreadPoolExecutor(max_workers=min(len(tasks), 8)) as ex:
        for name, value, error in ex.map(run, tasks.items()):
            if error is not None:
                result["errors"][name] = error
            else:
                result[name] = value

def save(payload):
    with open(OUT, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False)
`;

function searchTaskMessage(jobId: number, query: string): string {
  const script = `${PY_COMMON}
from urllib.parse import quote
try:
    data = call("/api/meta/tickers/search?q=%s&asset_type=a-share,fund-etf&limit=20" % quote(${JSON.stringify(query)}))
    items = []
    for it in data.get("item") or []:
        code = it.get("thscode") or ""
        if len(code) == 9 and code[6] == ".":
            items.append({
                "thscode": code,
                "ticker": it.get("ticker"),
                "name": it.get("name"),
                "exchange": it.get("exchange"),
                "assetType": it.get("asset_type") or "a-share",
                "listDate": it.get("list_date"),
            })
    save({"error": None, "items": items})
except Exception as e:
    save({"error": str(e), "items": []})
print("saved", OUT)
`;
  return `${taskPreamble(jobId, "saveSearchResults", `用同花顺接口搜索 A 股/ETF「${query}」`)}\n${script}\`\`\``;
}

function pricesTaskMessage(
  jobId: number,
  items: { thscode: string; assetType: string }[],
  saveAction: string,
  what: string,
): string {
  const script = `${PY_COMMON}
ITEMS = ${JSON.stringify(items)}
try:
    shares = [i["thscode"] for i in ITEMS if i["assetType"] != "fund-etf"]
    etfs = [i["thscode"] for i in ITEMS if i["assetType"] == "fund-etf"]
    items = []
    # Batched calls only (one per asset class, one valuation call for
    # every A-share feeding the list tier badges), run in parallel.
    # Valuation failure must not block the price save: best-effort flag.
    def fetch_valuations():
        try:
            return True, call("/api/a-share/valuations/snapshot?thscodes=%s" % ",".join(shares))
        except Exception:
            return False, {}
    tasks = {}
    if shares:
        tasks["valuations"] = fetch_valuations
        tasks["shares"] = lambda: call("/api/a-share/prices/snapshot?thscodes=%s" % ",".join(shares))
    if etfs:
        tasks["etfs"] = lambda: call("/api/fund/market/snapshot?thscode=%s" % ",".join(etfs))
    got = parallel(tasks)
    valuation_ok, vdata = got.get("valuations") or (False, {})
    vals = {}
    for it in (vdata.get("item") or []):
        vals[it.get("thscode")] = {
            "peTtm": it.get("pe_ttm"),
            "peMrq": it.get("pe_mrq"),
            "pbMrq": it.get("pb_mrq"),
        }
    if shares:
        for it in (got["shares"].get("item") or []):
            v = vals.get(it.get("thscode")) or {}
            items.append({
                "thscode": it.get("thscode"),
                "lastPrice": it.get("last_price"),
                "changePct": it.get("price_change_ratio_pct"),
                "peTtm": v.get("peTtm"),
                "peMrq": v.get("peMrq"),
                "pbMrq": v.get("pbMrq"),
            })
    if etfs:
        items += [{
            "thscode": it.get("thscode"),
            "lastPrice": it.get("last_price"),
            "changePct": it.get("price_change_ratio_pct"),
        } for it in (got["etfs"].get("item") or [])]
    save({"error": None, "valuationOk": valuation_ok, "items": items})
except Exception as e:
    save({"error": str(e), "items": []})
print("saved", OUT)
`;
  return `${taskPreamble(jobId, saveAction, `${what}（${items.map((i) => i.thscode).join("、")}）`)}\n${script}\`\`\``;
}

function detailTaskMessage(jobId: number, ref: StockRef): string {
  const now = Date.now();
  // 400 calendar days of forward-adjusted daily bars: the chart shows
  // the last 366, the technical indicators use all of it (same window
  // and formulas as technical_analysis/scripts/ta.py).
  const start = now - 400 * 24 * 60 * 60 * 1000;
  const chartStart = now - 366 * 24 * 60 * 60 * 1000;
  const reports = reportCandidates();
  const script = `${PY_COMMON}
REF = ${JSON.stringify(ref)}
CODE = REF["thscode"]
IS_ETF = REF.get("assetType") == "fund-etf"

def snapshot():
    if IS_ETF:
        data = call("/api/fund/market/snapshot?thscode=" + CODE)
    else:
        data = call("/api/a-share/prices/snapshot?thscodes=" + CODE)
    items = data.get("item") or []
    if not items:
        raise RuntimeError("接口未返回该股票的行情快照")
    it = items[0]
    return {"timestamp": data.get("timestamp"), "item": {
        "lastPrice": it.get("last_price"),
        "priceChange": it.get("price_change"),
        "priceChangeRatioPct": it.get("price_change_ratio_pct"),
        "openPrice": it.get("open_price"),
        "highPrice": it.get("high_price"),
        "lowPrice": it.get("low_price"),
        "prevPrice": it.get("prev_price"),
        "volume": it.get("volume"),
        "turnover": it.get("turnover"),
    }}

_bars_cache = {}

def fetch_bars():
    if "error" in _bars_cache:
        raise _bars_cache["error"]
    if "items" not in _bars_cache:
        try:
            if IS_ETF:
                data = call("/api/fund/market/historical?thscode=%s&interval=1d&start=%d&end=%d" % (CODE, ${start}, ${now}))
            else:
                data = call("/api/a-share/prices/historical?thscode=%s&interval=1d&start=%d&end=%d&adjust=forward" % (CODE, ${start}, ${now}))
        except Exception as e:
            _bars_cache["error"] = e
            raise
        items = sorted(data.get("item") or [], key=lambda b: b.get("date_ms") or 0)
        _bars_cache["items"] = items
        _bars_cache["timestamp"] = data.get("timestamp")
    return _bars_cache["timestamp"], _bars_cache["items"]

def history():
    timestamp, items = fetch_bars()
    bars = [{
        "dateMs": b.get("date_ms"),
        "open": b.get("open_price"),
        "high": b.get("high_price"),
        "low": b.get("low_price"),
        "close": b.get("close_price"),
        "volume": b.get("volume"),
        "turnover": b.get("turnover"),
    } for b in items if (b.get("date_ms") or 0) >= ${chartStart}]
    return {"timestamp": timestamp, "bars": bars}

# Technical indicators, formulas identical to
# ~/workspace/custom-skills/technical_analysis/scripts/ta.py (MACD
# 12/26/9 EMA seeded with first close, Bollinger 20/2 population SD,
# TD sequential close vs 4 days ago, volume ratio vs prior 5 days
# excluding today), plus the backtest events: lower-band break and
# reclaim within 5 trading days, MA60 deviation, 60-day high distance.
EMPTY_TECH = {
    "date": None, "close": None, "bars": 0,
    "ma5": None, "ma10": None, "ma20": None, "ma60": None, "ma120": None,
    "deviationMa60Pct": None, "dist60dHighPct": None,
    "high60": None, "low60": None, "chg5dPct": None, "chg20dPct": None,
    "macd": {"dif": None, "dea": None, "hist": None, "histPrev": None,
             "zeroAxis": None, "lastCrossType": None, "lastCrossDate": None,
             "lastCrossTradingDaysAgo": None, "lastCrossDif": None},
    "bollinger": {"upper": None, "mid": None, "lower": None,
                  "bandwidthPct": None, "pctB": None, "belowLower": False,
                  "reclaim": False, "breakDate": None, "reclaimDate": None,
                  "reclaimTradingDaysAgo": None},
    "nineTurn": {"buyCount": 0, "sellCount": 0, "last9Type": None,
                 "last9Date": None, "last9TradingDaysAgo": None},
    "volume": {"volRatio": None, "vol5dVsPrev5dPct": None},
    "turnoverRate": {"todayPct": None, "avg60Pct": None, "ratio": None, "error": None},
    "obv": {"trend10d": None},
    "atr": {"value": None, "prevValue": None, "vsPrev14": None},
    "notices": {"error": None, "applicable": True, "items": []},
}

def technical(notices, auction):
    import datetime
    _ts, items = fetch_bars()
    bars = [b for b in items if b.get("close_price") is not None]
    if len(bars) < 30:
        raise RuntimeError("日K数据不足 30 根，无法计算技术指标")
    close = [b["close_price"] for b in bars]
    vol = [b.get("volume") or 0 for b in bars]
    cst = datetime.timezone(datetime.timedelta(hours=8))
    dates = [datetime.datetime.fromtimestamp(b["date_ms"] / 1000, cst).strftime("%Y-%m-%d") for b in bars]
    n = len(close)
    def ema(vals, period):
        k = 2 / (period + 1)
        out = [vals[0]]
        for v in vals[1:]:
            out.append(v * k + out[-1] * (1 - k))
        return out
    def sma(vals, period):
        return [sum(vals[i - period + 1:i + 1]) / period if i >= period - 1 else None for i in range(len(vals))]
    dif = [a - b for a, b in zip(ema(close, 12), ema(close, 26))]
    dea = ema(dif, 9)
    hist = [(a - b) * 2 for a, b in zip(dif, dea)]
    cross_type = cross_date = None
    cross_ago = cross_dif = None
    for i in range(n - 1, 0, -1):
        if dif[i - 1] <= dea[i - 1] and dif[i] > dea[i]:
            cross_type, cross_date, cross_ago, cross_dif = "金叉", dates[i], n - 1 - i, round(dif[i], 3)
            break
        if dif[i - 1] >= dea[i - 1] and dif[i] < dea[i]:
            cross_type, cross_date, cross_ago, cross_dif = "死叉", dates[i], n - 1 - i, round(dif[i], 3)
            break
    ma20 = sma(close, 20)
    def sd(vals):
        m = sum(vals) / len(vals)
        return (sum((x - m) ** 2 for x in vals) / len(vals)) ** 0.5
    upper = [ma20[i] + 2 * sd(close[i - 19:i + 1]) if ma20[i] else None for i in range(n)]
    lower = [ma20[i] - 2 * sd(close[i - 19:i + 1]) if ma20[i] else None for i in range(n)]
    below = [lower[i] is not None and close[i] < lower[i] for i in range(n)]
    # Confirmation entry: first close back inside the band after a
    # below-band streak that started within the prior 5 trading days;
    # counts only when the reclaim is within the last 5 trading days
    # and price is still inside.
    reclaim = False
    break_date = reclaim_date = None
    reclaim_ago = None
    if not below[-1]:
        for r in range(n - 1, max(0, n - 6), -1):
            if below[r - 1] and not below[r]:
                s = r - 1
                while s > 0 and below[s - 1]:
                    s -= 1
                if r - s <= 5:
                    reclaim = True
                    break_date, reclaim_date, reclaim_ago = dates[s], dates[r], n - 1 - r
                break
    buy = sell = 0
    seq = []
    for i in range(n):
        if i >= 4 and close[i] < close[i - 4]:
            buy += 1
            sell = 0
        elif i >= 4 and close[i] > close[i - 4]:
            sell += 1
            buy = 0
        else:
            buy = sell = 0
        seq.append((buy, sell))
    last9_type = last9_date = None
    last9_ago = None
    for i in range(n - 1, -1, -1):
        if seq[i][0] == 9:
            last9_type, last9_date, last9_ago = "低9", dates[i], n - 1 - i
            break
        if seq[i][1] == 9:
            last9_type, last9_date, last9_ago = "高9", dates[i], n - 1 - i
            break
    vol_ma5 = sum(vol[-6:-1]) / 5 if n >= 6 else 0
    # 换手率 (ta.py): float shares ~= float_market_cap / last_price from
    # the auction snapshot; each day's turnover = volume / float shares.
    turnover_rate = {"todayPct": None, "avg60Pct": None, "ratio": None,
                     "error": auction.get("error")}
    float_shares = auction.get("floatShares")
    if float_shares:
        trs = [x / float_shares * 100 for x in vol]
        window = trs[-60:]
        avg60 = round(sum(window) / len(window), 2)
        turnover_rate = {
            "todayPct": round(trs[-1], 2),
            "avg60Pct": avg60,
            "ratio": round(trs[-1] / avg60, 2) if avg60 else None,
            "error": None,
        }
    # OBV 与 ATR (ta.py): OBV cumulative signed volume, trend today vs
    # 10 trading days ago; ATR(14) mean true range vs the 14 bars
    # ending 14 days ago. Bonus items only, never grading conditions.
    obv = [0]
    for i in range(1, n):
        obv.append(obv[-1] + (vol[i] if close[i] > close[i - 1] else -vol[i] if close[i] < close[i - 1] else 0))
    obv_trend = "上升" if obv[-1] > obv[-11] else "下降"
    highs = [b.get("high_price") or close[i] for i, b in enumerate(bars)]
    lows = [b.get("low_price") or close[i] for i, b in enumerate(bars)]
    def atr(end):
        return sum(max(highs[j] - lows[j], abs(highs[j] - close[j - 1]), abs(lows[j] - close[j - 1])) for j in range(end - 13, end + 1)) / 14
    atr_now = atr(n - 1)
    atr_prev = atr(n - 15)
    mas = {}
    for period in (5, 10, 20, 60, 120):
        series = sma(close, period)
        mas[period] = round(series[-1], 2) if series[-1] is not None else None
    high60 = max(b["high_price"] for b in bars[-60:] if b.get("high_price") is not None)
    low60 = min(b["low_price"] for b in bars[-60:] if b.get("low_price") is not None)
    def chg(days):
        if n > days and close[-1 - days]:
            return round((close[-1] / close[-1 - days] - 1) * 100, 2)
        return None
    return {
        "date": dates[-1], "close": close[-1], "bars": n,
        "ma5": mas[5], "ma10": mas[10], "ma20": mas[20],
        "ma60": mas[60], "ma120": mas[120],
        "deviationMa60Pct": round((close[-1] / mas[60] - 1) * 100, 2) if mas[60] else None,
        "dist60dHighPct": round((close[-1] / high60 - 1) * 100, 2) if high60 else None,
        "high60": high60, "low60": low60,
        "chg5dPct": chg(5), "chg20dPct": chg(20),
        "macd": {
            "dif": round(dif[-1], 3), "dea": round(dea[-1], 3),
            "hist": round(hist[-1], 3), "histPrev": round(hist[-2], 3),
            "zeroAxis": "上方" if dif[-1] > 0 else "下方",
            "lastCrossType": cross_type, "lastCrossDate": cross_date,
            "lastCrossTradingDaysAgo": cross_ago, "lastCrossDif": cross_dif,
        },
        "bollinger": {
            "upper": round(upper[-1], 2) if upper[-1] is not None else None,
            "mid": round(ma20[-1], 2) if ma20[-1] is not None else None,
            "lower": round(lower[-1], 2) if lower[-1] is not None else None,
            "bandwidthPct": round((upper[-1] - lower[-1]) / ma20[-1] * 100, 2) if ma20[-1] else None,
            "pctB": round((close[-1] - lower[-1]) / (upper[-1] - lower[-1]) * 100, 1) if upper[-1] is not None and upper[-1] != lower[-1] else None,
            "belowLower": below[-1],
            "reclaim": reclaim,
            "breakDate": break_date, "reclaimDate": reclaim_date,
            "reclaimTradingDaysAgo": reclaim_ago,
        },
        "nineTurn": {
            "buyCount": seq[-1][0], "sellCount": seq[-1][1],
            "last9Type": last9_type, "last9Date": last9_date,
            "last9TradingDaysAgo": last9_ago,
        },
        "volume": {
            "volRatio": round(vol[-1] / vol_ma5, 2) if vol_ma5 else None,
            "vol5dVsPrev5dPct": round((sum(vol[-5:]) / sum(vol[-10:-5]) - 1) * 100, 1) if n >= 10 and sum(vol[-10:-5]) else None,
        },
        "turnoverRate": turnover_rate,
        "obv": {"trend10d": obv_trend},
        "atr": {
            "value": round(atr_now, 3),
            "prevValue": round(atr_prev, 3),
            "vsPrev14": "收缩" if atr_now < atr_prev else "放大",
        },
        "notices": notices,
    }

def valuation():
    if IS_ETF:
        return {"timestamp": None, "item": None}
    data = call("/api/a-share/valuations/snapshot?thscodes=" + CODE)
    items = data.get("item") or []
    item = None
    if items:
        it = items[0]
        item = {
            "peTtm": it.get("pe_ttm"),
            "peMrq": it.get("pe_mrq"),
            "pbMrq": it.get("pb_mrq"),
            "psTtm": it.get("ps_ttm"),
            "pcfTtm": it.get("pcf_ttm"),
        }
    return {"timestamp": data.get("timestamp"), "item": item}

def financial():
    if IS_ETF:
        return {"report": None, "abilities": []}
    last_error = None
    empty = None
    for report in ${JSON.stringify(reports)}:
        try:
            data = call("/api/a-share/financials/indicators?thscode=%s&report=%s" % (CODE, report))
        except Exception as e:
            last_error = str(e)
            continue
        abilities = [{
            "ability": a.get("ability"),
            "indicators": [{"indexId": i.get("index_id"), "value": i.get("value")} for i in (a.get("indicators") or [])],
        } for a in (data.get("abilities") or [])]
        result = {"report": data.get("report") or report, "abilities": abilities}
        has_data = any(i["value"] is not None for a in abilities for i in a["indicators"])
        if has_data:
            return result
        if empty is None:
            empty = result
    if empty is not None:
        return empty
    raise RuntimeError(last_error or "财务指标接口未返回数据")

def fetch_notices():
    notices = {"error": None, "applicable": not IS_ETF, "items": []}
    if not IS_ETF:
        try:
            data = call("/api/news/notice/list?thscode=%s&ctime=0&limit=10&classify=all" % CODE)
            notices["items"] = [{"title": i.get("title") or "", "date": i.get("date")} for i in (data.get("items") or [])]
        except Exception as e:
            notices["error"] = str(e)
    return notices

def fetch_auction():
    # Float shares for the turnover rate (ta.py): float_market_cap /
    # last_price from the auction snapshot. Best-effort: any failure
    # leaves turnoverRate null with the error recorded, never blocks
    # the rest of the detail. ETFs skip it (口径不适用）.
    if IS_ETF:
        return {"floatShares": None, "error": "ETF 不适用个股换手率口径"}
    try:
        data = call("/api/a-share/auction/snapshot?thscodes=%s&stage=final" % CODE)
        items = data.get("item") or []
        if not items:
            raise RuntimeError("竞价快照未返回该股票")
        it = items[0]
        float_cap = it.get("float_market_cap")
        last_price = it.get("last_price")
        if not float_cap or not last_price:
            raise RuntimeError("竞价快照缺流通市值或现价")
        return {"floatShares": float_cap / last_price, "error": None}
    except Exception as e:
        return {"floatShares": None, "error": str(e)}

# All independent 同花顺 calls in parallel: snapshot, daily bars (one
# 400-calendar-day call, ~270 bars, serving both the 1-year chart and
# the technical indicators), valuation, financials, notices and the
# auction snapshot (float shares for 换手率）. The
# financial report fallback stays serial inside its own task (first
# candidate usually has data; parallelizing all periods would waste
# quota), but it no longer blocks the other sections.
fetched = parallel({
    "snapshot": lambda: section(snapshot, {"timestamp": None, "item": None}),
    "bars": lambda: section(lambda: {"timestamp": fetch_bars()[0]}, {"timestamp": None}),
    "valuation": lambda: section(valuation, {"timestamp": None, "item": None}),
    "financial": lambda: section(financial, {"report": None, "abilities": []}),
    "notices": fetch_notices,
    "auction": fetch_auction,
})
payload = {
    "thscode": REF["thscode"],
    "ticker": REF["ticker"],
    "name": REF["name"],
    "exchange": REF["exchange"],
    "assetType": REF.get("assetType") or "a-share",
    "technical": section(lambda: technical(fetched["notices"], fetched["auction"]), EMPTY_TECH),
    "snapshot": fetched["snapshot"],
    "history": section(history, {"timestamp": None, "bars": []}),
    "valuation": fetched["valuation"],
    "financial": fetched["financial"],
}
save(payload)
print("saved", OUT)
`;
  return `${taskPreamble(jobId, "saveStockDetail", `取 ${ref.name}（${ref.thscode}）的行情快照、近一年日K、估值、财务指标，并按 ta.py 口径计算技术指标（MACD/布林线/神奇九转/量比/换手率/OBV/ATR/均线）与近 5 日公告`)}\n${script}\`\`\``;
}


// Analysis: the script fetches and reduces real 同花顺 data to compact
// stats; the agent then writes the analysis strictly from those numbers.
function analysisTaskMessage(jobId: number, ref: StockRef): string {
  const now = Date.now();
  const start = now - 366 * 24 * 60 * 60 * 1000;
  const reports = reportCandidates();
  const isEtf = ref.assetType === "fund-etf";
  const script = `${PY_COMMON}
import statistics
REF = ${JSON.stringify(ref)}
CODE = REF["thscode"]
IS_ETF = ${isEtf ? "True" : "False"}
result = {"ref": REF, "errors": {}}

TASKS = {}

def snapshot():
    path = ("/api/fund/market/snapshot?thscode=" if IS_ETF else "/api/a-share/prices/snapshot?thscodes=") + CODE
    data = call(path)
    items = data.get("item") or []
    return {"timestamp": data.get("timestamp"), "item": items[0] if items else None}
TASKS["snapshot"] = snapshot

def trend():
    if IS_ETF:
        data = call("/api/fund/market/historical?thscode=%s&interval=1d&start=%d&end=%d" % (CODE, ${start}, ${now}))
    else:
        data = call("/api/a-share/prices/historical?thscode=%s&interval=1d&start=%d&end=%d&adjust=forward" % (CODE, ${start}, ${now}))
    bars = [b for b in (data.get("item") or []) if b.get("close_price") is not None]
    closes = [b["close_price"] for b in bars]
    vols = [b.get("volume") or 0 for b in bars]
    def ret(n):
        if len(closes) > n and closes[-1 - n]:
            return round((closes[-1] / closes[-1 - n] - 1) * 100, 2)
        return None
    def ma(n):
        return round(statistics.mean(closes[-n:]), 4) if len(closes) >= n else None
    hi, lo = max(closes), min(closes)
    return {
        "bars": len(bars),
        "firstDateMs": bars[0]["date_ms"], "lastDateMs": bars[-1]["date_ms"],
        "lastClose": closes[-1], "yearHigh": hi, "yearLow": lo,
        "positionPct": round((closes[-1] - lo) / (hi - lo) * 100, 1) if hi > lo else None,
        "fromHighPct": round((closes[-1] / hi - 1) * 100, 2),
        "ret5dPct": ret(5), "ret20dPct": ret(20), "ret60dPct": ret(60),
        "retYearPct": ret(len(closes) - 1),
        "ma20": ma(20), "ma60": ma(60),
        "volRatio20vs60": round(statistics.mean(vols[-20:]) / statistics.mean(vols[-60:]), 2) if len(vols) >= 60 and statistics.mean(vols[-60:]) else None,
        "recentCloses": closes[-10:],
    }
TASKS["trend"] = trend

if not IS_ETF:
    def valuation():
        data = call("/api/a-share/valuations/snapshot?thscodes=" + CODE)
        items = data.get("item") or []
        return {"timestamp": data.get("timestamp"), "item": items[0] if items else None}
    TASKS["valuation"] = valuation

    def financial():
        wanted = ["calculate_operating_income_yoy_growth_ratio","operating_income_yoy_growth_ratio","calculate_parent_holder_net_profit_yoy_growth_ratio","net_profit_yoy_growth_ratio","operating_profit_yoy_growth_ratio","total_assets_growth_ratio","sale_gross_margin","sale_net_interest_ratio","total_assets_net_ratio","index_weighted_avg_roe","index_deduct_weighted_avg_roe","assets_debt_ratio","current_ratio","quick_ratio","cash_ratio","earned_interest_multiple","inventory_turnover_ratio","receive_account_turnover_ratio","net_profit_cash_content","operating_cash_flow_net_divide_income","cash_operating_index","operating_cash_net_yoy_growth_ratio"]
        for report in ${JSON.stringify(reports)}:
            data = call("/api/a-share/financials/indicators?thscode=%s&report=%s" % (CODE, report))
            flat = {}
            for a in data.get("abilities") or []:
                for i in a.get("indicators") or []:
                    if i.get("index_id") in wanted and i.get("value") is not None:
                        flat[i["index_id"]] = i["value"]
            if flat:
                return {"report": data.get("report") or report, "indicators": flat}
        return {"report": None, "indicators": {}}
    TASKS["financial"] = financial

    def income():
        data = call("/api/a-share/financials/income-statements?thscode=%s&period=quarterly&limit=8" % CODE)
        rows = []
        for it in data.get("item") or []:
            rows.append({
                "fiscalYear": it.get("fiscal_year"), "fiscalPeriod": it.get("fiscal_period"),
                "periodEndMs": it.get("period_end_ms"), "reportDateMs": it.get("report_date_ms"),
                "operatingIncome": it.get("operating_income"),
                "parentNetProfit": it.get("parent_holder_net_profit"),
                "basicEps": it.get("basic_eps"),
            })
        return rows
    TASKS["income"] = income

    def dragon():
        data = call("/api/a-share/special-data/dragon-tiger-list")
        mine = [it for it in (data.get("stock_items") or []) if it.get("thscode") == CODE]
        return {"tradeDate": data.get("trade_date"), "items": mine}
    TASKS["dragonTiger"] = dragon

if IS_ETF:
    def fund_profile():
        data = call("/api/fund/profile/detail?thscode=" + CODE)
        items = data.get("item") or []
        return {"timestamp": data.get("timestamp"), "item": items[0] if items else None}
    TASKS["fundProfile"] = fund_profile

def news():
    from urllib.parse import quote
    data = call("/api/news/stock/timeline-list?thscode=%s&offset=first&size=6" % CODE)
    return [{"title": i.get("title"), "source": i.get("source"), "publishTimeMs": i.get("publish_time_ms"), "summary": (i.get("summary") or "")[:200]} for i in (data.get("items") or [])]
TASKS["news"] = news

parallel_grab(result, TASKS)
save(result)
print("saved", OUT)
`;
  return [
    `你是「炒股小助手」空间（slug: ge-gu-cha-xun）的个股分析任务，jobId=${jobId}。要分析：${ref.name}（${ref.thscode}${isEtf ? "，ETF" : ""}）。`,
    "",
    "步骤：",
    `1. 把下面脚本原样写入 /tmp/ge-gu-job-${jobId}.py 并运行 python3 /tmp/ge-gu-job-${jobId}.py，结果 JSON 在 /tmp/ge-gu-job-${jobId}.json。`,
    "2. 读这个 JSON。行情/估值/财报/新闻数字只能来自它，errors 里有的板块如实说数据获取失败，不要编造、不要用记忆里的数字补充。income 是近 8 个季度利润表（营收、归母净利润、基本 EPS，均为年初累计口径）。",
    isEtf
      ? "2.5 ETF 不做个股估值档位（valuationTier 填「不适用」），只谈跟踪指数位置与溢价风险。"
      : "2.5 估值口径（校准版，源自 equity_research skill，可先读 ~/workspace/custom-skills/equity_research/SKILL.md；旧口径 PEG 0.8-1.2 算合理太严、会把多数 A 股标成高估，禁止再用）：①可比公司为主——PE/PB/PS 先和板块中位数、代表性同行比，贵贱结论必须先按增速与 ROE 差异调整（增速/ROE 明显高于同行、龙头地位可以支撑溢价，反之应折价，溢价折价都要写理由）。②PEG 只做增速校准，A 股分档：PEG<1 低估倾向、1-1.8 合理、1.8-2.8 偏高、>2.8 高估；增速为负、一次性或明显不可持续时不要硬算 PEG，改用 PB/PS 对板块中位数判断并说明；增速异常高时按可持续增速打折再算并说明。③档位由现价对合理区间的位置定：低于区间下限 10% 以上才「低估」，下限附近到上限之间「合理」，高于上限但未超上限 30%「偏高」，高出上限 30% 以上才「高估」。④周期股用 PB 与中周期盈利口径、不用景气顶点/谷底 PE；亏损股用 PB/PS 对板块；银行保险看 PB 对 ROE。有现金流数据时可用市现率/自由现金流收益率做粗略 sanity check，没有就不要编 DCF。",
    isEtf
      ? "2.6 ETF 不套个股六模块框架：research 填 {companyType:「ETF，不适用个股六模块框架」, overlay:「」, modules: []}，frameworkVersion 填 3。"
      : "2.6 分析框架（china_stock_research 精简版，用户 2026-12-15 要求：数据太冗余、精简一点、不确定的点不用标注）：先读 ~/workspace/custom-skills/china_stock_research/SKILL.md 与 references/analysis-pattern-selector.md，判断公司类型（业务转型 / 项目订单型 / 重资产爬坡 / 周期价格驱动 / 消费品牌渠道 / 受监管医疗医药 / 出口制造供应链 / 政策敏感，可主+次），选对应 overlay 读一遍（IDC overlay 只在公司确属该类型时用）。然后按六模块组织 research：strategy 战略转型、business 业务拆解与订单质量、financial 财务健康、moat 行业竞争与护城河、risk 风险预警与催化剂（重要新闻与龙虎榜归这里）、valuation 估值策略（按 2.5 口径给档位与合理区间）。精简硬要求（总长度约为旧版一半，手机一屏半读完）：每模块只留最关键的 1-3 条——facts 1-2 条（每条≤70字，只写最能支撑判断的数字/事件，关键数字保留日期或报告期即可，不要罗列来源全称、不要堆多个同类指标）、interpretation 一句判断≤90字（不复述 facts 的数字）；openQuestions 固定填空数组 []，禁止写待验证问题、不确定、查不到、未披露之类的标注——拿不准或查不到的点直接不写，只写核实过的；同一数字全篇只出现一次（估值数字只在 valuation 模块和 profile 里，财务数字只在 financial 模块，verdict/bigNews/riskAnalysis 不再重复罗列模块里的数字）；与公司类型无关或确无新信息的模块，facts 写 1 条现状、interpretation 一句带过，不硬凑。六模块与 verdict/valuationTier/risks 结论必须一致（同一档位、同一风险判断）",
    isEtf
      ? "3. ETF 不套个股字段：用 fundProfile 和公开资料查清它跟踪什么指数、成分方向（主要行业/代表成分）、规模与费率；profile.sector 写跟踪指数与方向，profile.mainBusiness 写成分方向说明，profile.fairValue 和 profile.shareholders 填 unavailableReason 说明 ETF 不适用个股合理估值/股东户数（查得到基金持有人户数可填 shareholders 并注明来源报告期）。查不到就明说查不到，不要编。"
      : `3. 补四块资料（详情页要分块展示，每块都要标注来源与日期/报告期，查不到就填 unavailableReason 明说查不到，绝不编造）：(a) 所属板块与同行对比：先用公开资料（网络搜索，优先公司年报、交易所、巨潮资讯、东方财富/同花顺公开页面）查 ${ref.name} 的申万行业与主要概念板块；再用同花顺 helper 取行业成分与同行估值：python3 ${HELPER} '/api/a-share-index/catalog/ths-index-list?tag=industry' 找名称最贴合的同花顺行业指数，python3 ${HELPER} '/api/a-share-index/constituents/ths-stock-list?thscode=<行业指数代码>' 取成分股（确认本股在成分里，不在就换更贴合的行业指数），再分批（每批≤30个代码）python3 ${HELPER} '/api/a-share/valuations/snapshot?thscodes=<逗号分隔成分代码>' 取全部成分估值，算板块 PE(TTM) 中位数（只计 0<PE<200 的成分）和 PB 中位数（只计 PB>0），记样本数；挑 4-6 家代表性同行（知名/规模大的，不含本股）填 peers（名称、代码、PE TTM、PB，数字必须来自这批估值快照）。helper 失败或找不到贴合行业指数时，改用公开资料定同行名单、helper 批量取这几家估值，中位数标注为同行样本中位数。(b) 股东户数：网络搜索最新股东户数及此前 2-4 期（季报/年报披露口径），记报告期、户数、环比变化；优先巨潮/交易所/东方财富股东户数页面，注明来源。户数减少=筹码趋集中、增加=趋分散，结合股价位置一句解读，但不要断言主力进出。(c) 主营业务与营收构成：网络搜索最新年报（或半年报）分产品/分业务收入占比，记报告期与各块占比/金额，通俗一句说明公司主要靠什么赚钱；与 income 的营收规模对得上再写，对不上或查不到占比就只写定性主营并在 unavailableReason 说明占比查不到。(d) 合理估值区间：按 2.5 的校准口径推导并写清——EPS(TTM)≈现价÷PE(TTM)（PE 为正时），每股净资产≈现价÷PB；合理 PE 区间以板块 PE 中位数为锚、按本股相对板块的增速与 ROE 差调整溢价/折价（理由写明），再用 PEG 分档×可持续增速交叉验证（合理 PEG 大致 1-1.8，增速为负或不可持续时不做 PEG 交叉验证，改说明 PB/PS 对板块的位置）；两种口径冲突时以可比公司为主并写明取舍，不要机械取高。合理 PB 区间结合 ROE 与板块 PB 中位数；合理股价区间=EPS(TTM)×合理 PE 区间，并用每股净资产×合理 PB 区间交叉验证。PE 为负或缺失时改用 PB/PS 口径推导并说明，周期股用中周期盈利/PB，银行保险用 PB 对 ROE，实在无法推导就填 unavailableReason。当前价在区间下方/区间内/上方及偏离百分比要写明，档位按 2.5③由现价对区间位置定（高出上限 30% 以上才配「高估」，不要因为 PEG 单项偏高就直接标高估）。(e) 六模块证据：用公开资料（优先公司年报/季报、巨潮资讯、交易所公告，其次东方财富/同花顺公开页面）核查战略与业务两块的关键事实——主营构成变化、新业务收入占比、重大合同/在手订单、客户集中、产能与资本开支、政策/集采/牌照等按公司类型取舍；只核查能进模块最关键 1-3 条的事实，关键数字保留日期即可；查不到或拿不准的直接不写，不要标注不确定。不要为了凑模块去查无关资料，也不要引用无出处的自媒体说法当事实。`,
    `4. 写分析 JSON 到 /tmp/ge-gu-analysis-${jobId}.json。用户明确不要逐日涨跌流水。字段：thscode（"${ref.thscode}"）、verdict（一句话总判断，≤50字，点明估值档位——用「低估/合理/偏高/高估」的说法与 valuationTier 一致——与最大风险；无明显风险就说暂无明显风险）、bigNews（大新闻简版≤200字：只挑真正重要的 1-2 条，写日期+为什么重要；没有就一句话「近期无重大新闻」。龙虎榜上榜写在这里。不重复 risk 模块已写的内容）、valuation（估值合理性简版≤350字：先给档位结论「低估/合理/偏高/高估」之一，再写合理 PE/PB 区间、合理股价区间与当前价位置，然后一句可比公司位置（对板块中位数、按增速/ROE 差调整后贵还是便宜）、一句 PEG 校准（数值与分档，或不用 PEG 的理由）；只带最关键的 PE/PB、增速（注明报告期）、ROE，不要罗列全部指标${isEtf ? "；ETF 写明个股估值不适用，改谈跟踪指数位置与溢价风险，档位写「不适用」" : ""}）、valuationTier（与 valuation 里档位结论完全一致，只能是「低估」「合理」「偏高」「高估」${isEtf ? "「不适用」" : ""}之一）、valuationBasis（一句档位依据，带关键数字，≤60字，要能看出板块对比结论与 PEG 分档或不用 PEG 的理由）、valuationStandard（固定填数字 2，表示校准版估值口径）、frameworkVersion（固定填数字 3，表示六模块精简版）、research（六模块结构化研究，按 2.6 写；ETF 按 2.6 填空 modules）：{companyType（公司类型判断，如「消费品牌（白酒）」或「项目订单型（基建）+政策敏感」，≤40字）,overlay（固定填空字符串，不展示）,modules:[{key（依次 strategy/business/financial/moat/risk/valuation，六个齐全、顺序固定）,title（依次「战略转型」「业务拆解与订单质量」「财务健康」「行业竞争与护城河」「风险预警与催化剂」「估值策略」）,facts（1-2 条，每条≤70字，关键数字只保留日期/报告期，不罗列来源）,interpretation（一句判断≤90字，不复述数字）,openQuestions（固定空数组 []）}]}、profile（结构化四块，详情页分块展示，数字与 valuation 正文必须一致）：{fairValue:{peLow,peHigh,pbLow,pbHigh,priceLow,priceHigh,currentPrice（现价，来自 snapshot）,position（当前价相对合理区间的位置一句话，带偏离百分比）,basis（推导依据简版≤180字：板块中位数锚与溢价折价调整、PEG 交叉验证或不用 PEG 的理由）,unavailableReason（无法推导时填原因，其余数字填 null）},sector:{industry（申万行业，如「食品饮料—白酒」）,concepts（主要概念板块数组，≤8个）,sectorName（对比用的同花顺行业指数名或「同行样本」）,sectorPeMedian,sectorPbMedian,sectorSampleSize（中位数样本数）,comparison（这只股在同行里贵还是便宜、为什么，≤150字；按增速与 ROE 差异调整后下结论）,peers:[{name,thscode,peTtm,pbMrq}]（4-6家，不含本股）,source（来源，如「同花顺金融数据 API 行业成分与估值快照；行业分类据公司年报」）,asOf（数据日期）,unavailableReason},shareholders:{count（最新股东户数，户）,prevCount（上一期户数）,changePct（环比变化百分比，带正负）,period（报告期，如「2026年三季报（截至9月30日）」）,trend:[{period,count}]（近几期，旧到新）,interpretation（筹码集中/分散一句解读）,source,asOf,unavailableReason},mainBusiness:{summary（通俗说明主要靠什么营收）,revenueMix:[{name,sharePct（占营收百分比）,revenueText（金额文本，如「约 328 亿元」）}],period（报告期）,source,asOf,unavailableReason}}、riskAnalysis（风险分析简版≤250字：只讲最值得提醒的 1-3 条风险及触发信号，不重复 risk 模块数字；没有明显风险就一句话「暂无明显风险」）、hasRisk（布尔值：有值得提醒的风险填 true，页面标红；暂无明显风险填 false）、risks（字符串数组，hasRisk 为 true 时 1-3 条风险要点短句，为 false 时空数组）、trendBrief（一句走势背景≤60字，不要逐日涨跌）、dataTime（行情数据时间，如 12月14日 10:02，取 snapshot.timestamp 换算 Asia/Shanghai；没有则 null）。中文，数字带单位和正负号。不要给买卖指令，只做信息分析；合理区间是推导估计，要让 basis 看得出是估计而非承诺。`,
    `5. 调用空间 ge-gu-cha-xun 的 saveAnalysis 动作，参数 {"jobId": ${jobId}, "payloadFile": {"$file": "/tmp/ge-gu-analysis-${jobId}.json"}}。`,
    "6. 脚本失败时把 {\"error\": \"...\"} 写进同一个分析 JSON 文件再调用 saveAnalysis，不要重试超过一次。保存完结束，不要在聊天里汇报分析内容。",
    "",
    "脚本如下：",
    "```python",
    script,
    "```",
  ].join("\n");
}

// Briefing （新版式 2026-12-14, user-confirmed, modeled on 平安证券今日早评
// but holdings-focused): 市场研判 / 重要资讯 / 持仓动向. The script fetches
// overnight flash news （美股 21107 / A股 21103 / 港股 21105, paged back to the
// previous trading day's close), per-holding notices, quotes, indices,
// valuations and dragon-tiger; the agent writes the three sections and saves
// via saveBriefing. Holdings without important changes are not named.
function briefingTaskMessage(
  jobId: number,
  refs: StockRef[],
  group?: { groupId: number; groupName: string },
): string {
  const scope = group ? `自选组「${group.groupName}」` : "持仓";
  const thirdSection = group ? "组内动向" : "持仓动向";
  const saveCall = group
    ? `saveGroupBriefing 动作，参数：jobId=${jobId}，groupId=${group.groupId}，`
    : `saveBriefing 动作，参数：jobId=${jobId}，source="manual"，`;
  const saveName = group ? "saveGroupBriefing" : "saveBriefing";
  const script = `${PY_COMMON}
import time
REFS = ${JSON.stringify(refs)}
result = {"holdings": REFS, "errors": {}, "generatedAtMs": int(time.time() * 1000)}

TASKS = {}

def snapshots():
    shares = [r["thscode"] for r in REFS if r["assetType"] != "fund-etf"]
    etfs = [r["thscode"] for r in REFS if r["assetType"] == "fund-etf"]
    items = []
    ts = None
    if shares:
        data = call("/api/a-share/prices/snapshot?thscodes=%s" % ",".join(shares))
        ts = data.get("timestamp")
        items += data.get("item") or []
    if etfs:
        data = call("/api/fund/market/snapshot?thscode=%s" % ",".join(etfs))
        items += data.get("item") or []
    return {"timestamp": ts, "items": items}
TASKS["snapshots"] = snapshots

def indices():
    data = call("/api/a-share-index/prices/snapshot?thscodes=000001.SH,399001.SZ,399006.SZ")
    return {"timestamp": data.get("timestamp"), "items": data.get("item") or []}
TASKS["indices"] = indices

def dragon():
    data = call("/api/a-share/special-data/dragon-tiger-list")
    codes = {r["thscode"] for r in REFS}
    return {"tradeDate": data.get("trade_date"),
            "mine": [it for it in (data.get("stock_items") or []) if it.get("thscode") in codes]}
TASKS["dragonTiger"] = dragon

def valuations():
    shares = [r["thscode"] for r in REFS if r["assetType"] != "fund-etf"]
    if not shares:
        return {"items": []}
    data = call("/api/a-share/valuations/snapshot?thscodes=%s" % ",".join(shares))
    return {"timestamp": data.get("timestamp"), "items": data.get("item") or []}
TASKS["valuations"] = valuations

# Overnight flash: page each column back to roughly the previous trading
# day's close (weekend-aware), dedupe across columns (tags overlap heavily).
def flash():
    import datetime
    cst = datetime.timezone(datetime.timedelta(hours=8))
    now = datetime.datetime.now(cst)
    cutoff = now.replace(hour=15, minute=0, second=0, microsecond=0)
    if now < cutoff:
        cutoff -= datetime.timedelta(days=1)
    while cutoff.weekday() >= 5:
        cutoff -= datetime.timedelta(days=1)
    cutoff_ms = int(cutoff.timestamp() * 1000)
    def fetch_column(tag_id, label):
        found = {}
        seq = "0"
        for _ in range(8):
            data = call("/api/news/flash/list?tag_id=%d&seq=%s" % (tag_id, seq))
            items = data.get("items") or []
            if not items:
                break
            for it in items:
                t = it.get("create_time_ms") or 0
                if t >= cutoff_ms and it.get("id") not in found:
                    found[it.get("id")] = {
                        "column": label,
                        "title": it.get("title"),
                        "summary": (it.get("summary") or "")[:160],
                        "createTimeMs": t,
                    }
            seq = items[-1].get("seq") or "0"
            if (items[-1].get("create_time_ms") or 0) < cutoff_ms:
                break
        return found
    seen = {}
    columns = parallel({label: (lambda t=tag_id, l=label: fetch_column(t, l)) for tag_id, label in [(21107, "美股"), (21103, "A股"), (21105, "港股")]})
    for found in columns.values():
        for item_id, item in found.items():
            seen.setdefault(item_id, item)
    out = sorted(seen.values(), key=lambda x: x["createTimeMs"], reverse=True)
    return {"sinceMs": cutoff_ms, "items": out[:160]}
TASKS["flash"] = flash

def holding_notices():
    def fetch(code):
        try:
            data = call("/api/news/notice/list?thscode=%s&ctime=0&limit=6&classify=all" % code)
            return [{"title": i.get("title"), "date": i.get("date")} for i in (data.get("items") or [])]
        except Exception as e:
            return [{"title": "公告获取失败：" + str(e), "date": None}]
    codes = [r["thscode"] for r in REFS if r["assetType"] != "fund-etf"]
    return parallel({c: (lambda c=c: fetch(c)) for c in codes})
TASKS["holdingNotices"] = holding_notices

def holding_news():
    def fetch(code):
        try:
            data = call("/api/news/stock/timeline-list?thscode=%s&offset=first&size=3" % code)
            return [{"title": i.get("title"), "source": i.get("source"), "publishTimeMs": i.get("publish_time_ms"), "summary": (i.get("summary") or "")[:160]} for i in (data.get("items") or [])]
        except Exception as e:
            return [{"title": "新闻获取失败：" + str(e)}]
    codes = [r["thscode"] for r in REFS]
    return parallel({c: (lambda c=c: fetch(c)) for c in codes})
TASKS["holdingNews"] = holding_news

parallel_grab(result, TASKS)
save(result)
print("saved", OUT)
`;
  return [
    `你是「炒股小助手」空间（slug: ge-gu-cha-xun）的${group ? `自选组「${group.groupName}」简报` : "盘前简报"}生成任务，jobId=${jobId}。${scope}共 ${refs.length} 只：${refs.map((r) => `${r.name}${r.thscode}`).join("、")}。`,
    "",
    "步骤：",
    `1. 把下面脚本原样写入 /tmp/ge-gu-job-${jobId}.py 并运行，结果 JSON 在 /tmp/ge-gu-job-${jobId}.json。`,
    `2. 读这个 JSON。所有事实和数字只能来自它：flash 是前一交易日收盘（flash.sinceMs）之后到现在的快讯（美股/A股/港股三栏已去重），holdingNotices 是${scope}各股最新公告，holdingNews 是个股新闻，snapshots/indices/valuations/dragonTiger 是行情。errors 里的板块如实说明获取失败。不要编造消息面，不要用记忆里的新闻补充；快讯里没有重大外围消息就如实写隔夜外围平静。快照是生成时刻的最新价，按 snapshots.timestamp 与当前 Asia/Shanghai 时间判断是盘前（上一交易日收盘表现）还是盘中，如实表述。`,
    `3. 调用空间 ge-gu-cha-xun 的 ${saveCall}title（如「12月15日${group ? `${group.groupName}简报` : "盘前简报"}」，Asia/Shanghai 当天日期），summary（一两句市场研判的结论：隔夜消息对今天开盘和${scope}意味着什么），body（正文，严格三段，参考平安证券「今日早评」的骨架但只讲和大盘、${scope}相关的；结论先行、像人说话、不流水账、不逐只列涨跌幅，全文约 600-900 字，一屏到一屏半）：`,
    `   【一、市场研判】一段话：前一交易日收盘后到今早的国外外围消息（美股、美联储、宏观地缘）加国内重要资讯（政策、经济数据），讲清对今天开盘和${scope}意味着什么，落到${scope}的行业结构上。`,
    `   【二、重要资讯】从 flash 里挑最重要的几条（通常 3-5 条），编号列出，每条一两句并点明和大盘或${scope}的关系；与${scope}和大盘无关的快讯（个股小消息、币圈、海外个股琐事）不列。全市场公告只有大到影响板块情绪的才顺带提。`,
    `   【三、${thirdSection}】只有有变化的股票才出现，没变化的不点名。重要公告的标准：会改变公司赚钱能力、估值或让股价明显波动的——业绩预告/财报大幅变脸、重大合同订单、重组并购、控股股东增减持或质押风险、回购注销、立案调查处罚、停牌、核心高管变动、行业政策直击。董事会决议、股东会通知、现金管理、投关记录、会计师变更、回购进展例行播报、融资买入数据都不报。只报前一交易日收盘后（周末则整个周末）的新公告/新闻，旧的长期事项不要重复念。估值和风险只在有新变化或值得提醒时讲一句，不逐只念 PE。全都没变化就只写一句「${group ? "组内无重要变化" : "持仓无重要变化"}。」（可以再补一句长期要盯的风险，但不要逐只陈列）。`,
    "   结尾一行：数据由同花顺金融数据 API 提供，截至（Asia/Shanghai 日期时间）。不构成投资建议。不要给买卖指令（买入/卖出/加仓/减仓）。",
    `4. 脚本失败时仍调用 ${saveName}，title 写「${group ? `${group.groupName}简报` : "盘前简报"}生成失败」，summary/body 写明失败原因。保存完结束，不要在聊天里汇报简报内容。`,
    "",
    "脚本如下：",
    "```python",
    script,
    "```",
  ].join("\n");
}

// ---- sector board （热门板块涨跌） ----
// Display order mirrors the user's reference screenshot （两列卡片网格，
// 图标+板块名+涨跌幅）. A股 codes verified against the 同花顺 catalog
// (tag=cn_concept / industry) on 2026-12-15; the tile shows the actual
// index name under the display name so AI算力→人工智能 is never hidden.
// 美股 has no 同花顺 sector endpoint, so each theme is proxied by a
// liquid US-listed sector/theme ETF from Yahoo Finance public daily
// bars (spark batch endpoint, chart endpoint as fallback), labeled as
// ETF 代理 on the page with the ticker on every tile.
const A_SHARE_SECTORS = [
  { name: "AI算力", icon: "🧠", code: "885728.TI", indexName: "人工智能" },
  { name: "CPO", icon: "💡", code: "886033.TI", indexName: "共封装光学(CPO)" },
  { name: "半导体", icon: "🔬", code: "881121.TI", indexName: "半导体（行业）" },
  { name: "存储", icon: "💾", code: "886042.TI", indexName: "存储芯片" },
  { name: "机器人", icon: "🤖", code: "886069.TI", indexName: "人形机器人" },
  { name: "云计算", icon: "☁️", code: "885362.TI", indexName: "云计算" },
  { name: "商业航天", icon: "🚀", code: "886078.TI", indexName: "商业航天" },
  { name: "自动驾驶", icon: "🚗", code: "885736.TI", indexName: "无人驾驶" },
  { name: "核电", icon: "⚛️", code: "885571.TI", indexName: "核电" },
  { name: "电网", icon: "⚡", code: "885311.TI", indexName: "智能电网" },
  { name: "军工", icon: "🛡️", code: "885700.TI", indexName: "军工" },
  { name: "新能源车", icon: "🔋", code: "885431.TI", indexName: "新能源汽车" },
  { name: "光伏", icon: "☀️", code: "885531.TI", indexName: "光伏概念" },
  { name: "锂电池", icon: "🔌", code: "885710.TI", indexName: "锂电池概念" },
  { name: "银行", icon: "🏦", code: "881155.TI", indexName: "银行（行业）" },
  { name: "创新药", icon: "💊", code: "886015.TI", indexName: "创新药" },
  { name: "油气", icon: "🛢️", code: "881107.TI", indexName: "油气开采及服务" },
  { name: "黄金", icon: "🥇", code: "885530.TI", indexName: "黄金概念" },
];
const US_SECTORS = [
  { name: "AI算力", icon: "🧠", code: "AIQ", indexName: "Global X 人工智能与科技 ETF" },
  { name: "半导体", icon: "🔬", code: "SMH", indexName: "VanEck 半导体 ETF" },
  { name: "存储", icon: "💾", code: "DRAM", indexName: "Roundhill Memory ETF" },
  { name: "机器人", icon: "🤖", code: "BOTZ", indexName: "Global X 机器人与人工智能 ETF" },
  { name: "云计算", icon: "☁️", code: "SKYY", indexName: "First Trust 云计算 ETF" },
  { name: "商业航天", icon: "🚀", code: "UFO", indexName: "Procure 太空 ETF" },
  { name: "自动驾驶", icon: "🚗", code: "DRIV", indexName: "Global X 自动驾驶与电动车 ETF" },
  { name: "核电", icon: "⚛️", code: "NLR", indexName: "VanEck 铀与核能 ETF" },
  { name: "电网", icon: "⚡", code: "GRID", indexName: "First Trust 智能电网 ETF" },
  { name: "军工", icon: "🛡️", code: "ITA", indexName: "iShares 航空航天与国防 ETF" },
  { name: "新能源", icon: "🔋", code: "ICLN", indexName: "iShares 全球清洁能源 ETF" },
  { name: "光伏", icon: "☀️", code: "TAN", indexName: "Invesco 太阳能 ETF" },
  { name: "锂电池", icon: "🔌", code: "LIT", indexName: "Global X 锂与电池科技 ETF" },
  { name: "银行金融", icon: "🏦", code: "XLF", indexName: "金融 SPDR ETF" },
  { name: "生物医药", icon: "💊", code: "XBI", indexName: "SPDR 生物科技 ETF" },
  { name: "能源", icon: "🛢️", code: "XLE", indexName: "能源 SPDR ETF" },
  { name: "铜/有色", icon: "🟠", code: "COPX", indexName: "Global X 铜矿 ETF" },
  { name: "黄金", icon: "🥇", code: "GLD", indexName: "SPDR 黄金 ETF" },
];

function cstDateKey(date: Date): string {
  return new Intl.DateTimeFormat("en-CA", {
    timeZone: "Asia/Shanghai",
  }).format(date);
}

// Wall-clock reading of an instant in a market's timezone. Intl carries
// the DST rules, so America/New_York needs no manual offset table.
interface ZonedClock {
  dateKey: string; // yyyy-mm-dd in that zone
  weekday: number; // 0 = Sunday .. 6 = Saturday, in that zone
  minutes: number; // minutes since midnight in that zone
}

const WEEKDAY_INDEX: Record<string, number> = {
  Sun: 0,
  Mon: 1,
  Tue: 2,
  Wed: 3,
  Thu: 4,
  Fri: 5,
  Sat: 6,
};

function zonedClock(date: Date, timeZone: string): ZonedClock {
  const parts = new Intl.DateTimeFormat("en-US", {
    timeZone,
    weekday: "short",
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    hourCycle: "h23",
  }).formatToParts(date);
  const get = (type: string) =>
    parts.find((p) => p.type === type)?.value ?? "";
  return {
    dateKey: `${get("year")}-${get("month")}-${get("day")}`,
    weekday: WEEKDAY_INDEX[get("weekday")] ?? 0,
    minutes: Number(get("hour")) * 60 + Number(get("minute")),
  };
}

// Session windows in local minutes. A股 lunch break (11:30-13:00) stays
// inside the window, but a snapshot taken after the morning close is
// settled for the whole break (nothing moves until 13:00). Holidays are
// not known to the clock; the fetch script decides intraday vs close
// from whether today's bar actually exists. Inside a session window a
// yesterday-dated close is never settled (holiday vs provider lag is
// indistinguishable, and the client does not poll while both groups
// are close-mode, so the cost is one fetch per page open); once the
// close has passed, the off-session rule proves the holiday from the
// fetch time and settles it.
const A_SHARE_OPEN_MIN = 9 * 60 + 30;
const A_SHARE_LUNCH_START_MIN = 11 * 60 + 30;
const A_SHARE_LUNCH_END_MIN = 13 * 60;
const A_SHARE_CLOSE_MIN = 15 * 60;
const US_OPEN_MIN = 9 * 60 + 30;
const US_CLOSE_MIN = 16 * 60;

function inSession(clock: ZonedClock, openMin: number, closeMin: number) {
  return (
    clock.weekday >= 1 &&
    clock.weekday <= 5 &&
    clock.minutes >= openMin &&
    clock.minutes < closeMin
  );
}

function shiftDateKey(dateKey: string, days: number): string {
  const [y = 1970, m = 1, d = 1] = dateKey.split("-").map(Number);
  const date = new Date(Date.UTC(y, m - 1, d + days));
  return date.toISOString().slice(0, 10);
}

// The most recent date whose session could already be complete at this
// clock reading: today once a weekday close has passed, otherwise the
// previous weekday. A holiday makes the true latest close older than
// this; the fetch time tells the two apart (see sectorGroupFresh).
function latestPossibleCloseDate(
  clock: ZonedClock,
  closeMin: number,
): string {
  if (
    clock.weekday >= 1 &&
    clock.weekday <= 5 &&
    clock.minutes >= closeMin
  ) {
    return clock.dateKey;
  }
  const daysBack =
    clock.weekday === 0 ? 2 : clock.weekday === 1 ? 3 : 1;
  return shiftDateKey(clock.dateKey, -daysBack);
}

// Which session phase a clock reading belongs to, for telling whether a
// boundary (open or close) was crossed since the fetch.
function sessionPhase(
  clock: ZonedClock,
  openMin: number,
  closeMin: number,
): string {
  return inSession(clock, openMin, closeMin)
    ? `live:${clock.dateKey}`
    : `off:${latestPossibleCloseDate(clock, closeMin)}`;
}

// A group counts as usable data when it carries a trade date and most
// tiles resolved; a couple of missing tiles (shown as --) do not block
// settling, but a failed/empty group must not settle forever.
function sectorGroupUsable(group: SectorBoardData["aShare"]): boolean {
  if (!group.tradeDate || group.items.length === 0) return false;
  const valid = group.items.filter((i) => i.changePct !== null).length;
  return valid >= Math.ceil(group.items.length * 0.75);
}

// Per-market freshness. The board refetches only when at least one
// market's group is not fresh, so a settled market never causes a fetch
// on its own — and while one market is intraday the other rides along
// in the same job, already settled for its next off-hours stretch.
function parseStamp(value: string | null, fallback: Date): Date {
  if (!value) return fallback;
  const parsed = new Date(value);
  return Number.isNaN(parsed.getTime()) ? fallback : parsed;
}

// Per-market freshness. Only the markets whose group is not fresh are
// refetched (see getSectorBoards / sectorTaskMessage), so a settled
// market never causes a fetch — not even while the other market is
// intraday and refreshing every 5 minutes.
function sectorGroupFresh(
  group: SectorBoardData["aShare"],
  boardFetchedAt: Date,
  now: Date,
  timeZone: string,
  openMin: number,
  closeMin: number,
  lunch?: { startMin: number; endMin: number },
): boolean {
  // Data time vs attempt time: holiday proof and intraday age read the
  // data stamp; anti-loop retry windows read the attempt stamp, so a
  // failed fetch neither loops nor falsely proves a holiday. Legacy
  // snapshots without per-group stamps fall back to the board stamp.
  const fetchedAt = parseStamp(group.fetchedAt, boardFetchedAt);
  const attemptedAt = parseStamp(group.attemptedAt, fetchedAt);
  const nowClock = zonedClock(now, timeZone);
  const fetchedClock = zonedClock(fetchedAt, timeZone);
  const attemptedClock = zonedClock(attemptedAt, timeZone);
  const ageMs = now.getTime() - fetchedAt.getTime();
  const attemptAgeMs = now.getTime() - attemptedAt.getTime();
  const attemptSamePhase =
    sessionPhase(nowClock, openMin, closeMin) ===
    sessionPhase(attemptedClock, openMin, closeMin);
  const retryWindowMs = SECTOR_BOUNDARY_GRACE_MIN * 60 * 1000;
  const usable = sectorGroupUsable(group);

  if (inSession(nowClock, openMin, closeMin)) {
    if (usable && group.mode === "intraday" && group.tradeDate === nowClock.dateKey) {
      // A股 lunch: a snapshot from after the morning close cannot
      // change until the afternoon session, so it serves the break.
      if (
        lunch &&
        nowClock.minutes >= lunch.startMin &&
        nowClock.minutes < lunch.endMin &&
        fetchedClock.dateKey === nowClock.dateKey &&
        fetchedClock.minutes >= lunch.startMin
      ) {
        return true;
      }
      // Intraday: 5-minute cache, and only a fetch from inside today's
      // session can hold today's moves.
      return (
        fetchedClock.dateKey === nowClock.dateKey &&
        fetchedClock.minutes >= openMin &&
        ageMs < SECTOR_INTRADAY_FRESH_MS
      );
    }
    // Close mode dated today inside the session window: the session
    // already ended early (US early close) and this is its final close.
    // Settled for the rest of the window.
    if (
      usable &&
      group.mode === "close" &&
      group.tradeDate === nowClock.dateKey &&
      fetchedClock.dateKey === nowClock.dateKey &&
      fetchedClock.minutes >= openMin + SECTOR_BOUNDARY_GRACE_MIN
    ) {
      return true;
    }
    // A close dated before today does NOT settle in-session: the clock
    // cannot tell a holiday from a provider still returning yesterday's
    // bars, and locking yesterday in for a whole trading day is worse
    // than refetching during a holiday session window. But a fetch
    // attempted inside today's session that just came back with
    // yesterday's close (or failed) is served for a short retry window
    // instead of looping fetch jobs on every recheck; the off-session
    // rule below settles it for good once the close has passed.
    // Entering the session with a pre-open cache always fetches: the
    // attempt predates today's open, so the window does not apply.
    return (
      attemptedClock.dateKey === nowClock.dateKey &&
      attemptedClock.minutes >= openMin &&
      attemptAgeMs < retryWindowMs
    );
  }

  // Outside the session. Anything but a usable close (an intraday
  // snapshot past its close, a failed group) refetches — once, for the
  // final close — unless that fetch just failed in this same phase.
  if (!usable || group.mode !== "close") {
    return attemptSamePhase && attemptAgeMs < SECTOR_FRESH_MS;
  }
  const latestClose = latestPossibleCloseDate(nowClock, closeMin);
  // Cached close is the latest completed session (or an early close
  // dated after it): settled until the market next opens, however old
  // the snapshot is — evening, weekend, next pre-open all reuse it.
  if (group.tradeDate !== null && group.tradeDate >= latestClose) {
    return true;
  }
  // Cached close predates the latest possible session. If the data
  // fetch itself happened after that session's close (plus grace), the
  // source already had its chance to return it and did not: that date
  // was a holiday and the cached close really is the latest. A fetch
  // from before that close proves nothing, so refetch for the newer
  // close — but not repeatedly within the retry window right after an
  // attempt that just returned this same data.
  const fetchedAfterLatestClose =
    fetchedClock.dateKey > latestClose ||
    (fetchedClock.dateKey === latestClose &&
      fetchedClock.minutes >= closeMin + SECTOR_BOUNDARY_GRACE_MIN);
  if (fetchedAfterLatestClose) return true;
  return attemptSamePhase && attemptAgeMs < retryWindowMs;
}

// Which markets need a fetch right now. A settled market is left out
// of the fetch job entirely, so e.g. US intraday refreshes never touch
// the 同花顺 quota for the already-closed A股 board.
function sectorFetchNeeds(
  board: SectorBoardData,
  boardFetchedAt: Date,
  now: Date,
): { aShare: boolean; us: boolean } {
  return {
    aShare: !sectorGroupFresh(
      board.aShare,
      boardFetchedAt,
      now,
      "Asia/Shanghai",
      A_SHARE_OPEN_MIN,
      A_SHARE_CLOSE_MIN,
      { startMin: A_SHARE_LUNCH_START_MIN, endMin: A_SHARE_LUNCH_END_MIN },
    ),
    us: !sectorGroupFresh(
      board.us,
      boardFetchedAt,
      now,
      "America/New_York",
      US_OPEN_MIN,
      US_CLOSE_MIN,
    ),
  };
}

// Intraday rule (user request 2026-12-15: 盘中就用当天的数据): while a
// market's session is running its group shows today's move vs the
// previous close (mode "intraday"); outside the session it shows the
// last completed close (mode "close": A股上一交易日 / 美股隔夜）.
// A股：today's forming daily bar carries the live close_price (verified
// 2026-12-15 against the index snapshot last_price), so the same
// historical-batch call serves both modes and a missing today-bar means
// holiday/weekend, never a mislabeled yesterday. 美股：Yahoo meta
// regularMarketChangePercent during the regular session (session bounds
// from currentTradingPeriod, epoch-based so DST and early closes are
// handled), daily bars otherwise. One group failing never blocks the
// other. Only the markets that need a fetch run at all: a settled
// close group is kept from cache by saveSectorBoards, so US intraday
// refreshes spend no 同花顺 quota on the closed A股 board and A股
// intraday refreshes skip Yahoo.
function sectorTaskMessage(
  jobId: number,
  needs: { aShare: boolean; us: boolean },
): string {
  const script = `${PY_COMMON}
import datetime, time, urllib.request
from zoneinfo import ZoneInfo

FETCH_A = ${needs.aShare ? "True" : "False"}
FETCH_US = ${needs.us ? "True" : "False"}
A_SECTORS = ${JSON.stringify(A_SHARE_SECTORS)}
US_SECTORS = ${JSON.stringify(US_SECTORS)}
CST = datetime.timezone(datetime.timedelta(hours=8))
ET = ZoneInfo("America/New_York")

def a_share_group():
    items = [dict(s, changePct=None) for s in A_SECTORS]
    by_code = {i["code"]: i for i in items}
    now_cst = datetime.datetime.now(CST)
    today = now_cst.date()
    minutes = now_cst.hour * 60 + now_cst.minute
    # Before the 9:30 open a today-dated bar is not a session yet.
    include_today = minutes >= 570
    now_ms = int(time.time() * 1000)
    start_ms = now_ms - 25 * 86400 * 1000
    results = {}
    errors = []
    codes = [s["code"] for s in A_SECTORS]
    # 18 indices in two batched calls (endpoint cap 10/call), in parallel.
    def fetch_batch(batch):
        try:
            return call("/api/a-share-index/prices/historical-batch?thscodes=%s&interval=1d&start=%d&end=%d" % (",".join(batch), start_ms, now_ms)), None
        except Exception as e:
            return None, str(e)
    batches = [codes[i:i + 10] for i in range(0, len(codes), 10)]
    for data, error in parallel({"b%d" % i: (lambda b=batch: fetch_batch(b)) for i, batch in enumerate(batches)}).values():
        if error is not None:
            errors.append(error)
            continue
        for group in data.get("item") or []:
            code = group.get("thscode")
            bars = []
            for b in group.get("item") or []:
                if b.get("close_price") is None or not b.get("date_ms"):
                    continue
                day = datetime.datetime.fromtimestamp(b["date_ms"] / 1000, CST).date()
                if day < today or (day == today and include_today):
                    bars.append((day, b["close_price"]))
            bars.sort()
            if len(bars) >= 2 and code in by_code and bars[-2][1]:
                results[code] = (round((bars[-1][1] / bars[-2][1] - 1) * 100, 4), bars[-1][0])
    trade_date = None
    intraday = False
    if results:
        trade_date = max(day for _, day in results.values())
        # A tile whose last bar predates the group's latest session would
        # mix sessions under one label; leave it as -- instead.
        for code, (change, day) in results.items():
            if day == trade_date:
                by_code[code]["changePct"] = change
        intraday = trade_date == today and minutes < 900 and now_cst.weekday() < 5
    error = None
    if errors and trade_date is None:
        error = "同花顺板块指数取数失败：" + errors[0]
    elif errors:
        error = "部分板块取数失败，下方为已取到的部分。"
    return {
        "mode": "intraday" if intraday else "close",
        "tradeDate": trade_date.isoformat() if trade_date else None,
        "source": "同花顺金融数据 API（概念/行业指数日线）",
        "error": error,
        "items": items,
    }

def yahoo_json(url):
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(req, timeout=25) as resp:
        return json.loads(resp.read().decode("utf-8"))

def us_change(resp):
    # resp: one chart/spark response. Returns (changePct, tradeDate,
    # intraday). Intraday uses Yahoo's regular-session change percent;
    # otherwise the last completed daily bar vs the one before it.
    meta = resp.get("meta") or {}
    now_ts = time.time()
    now_et = datetime.datetime.now(ET)
    today_et = now_et.date()
    reg = (meta.get("currentTradingPeriod") or {}).get("regular") or {}
    reg_start = reg.get("start")
    reg_end = reg.get("end")
    if reg_start and reg_end:
        in_session = reg_start <= now_ts < reg_end
        session_done_today = (
            reg_end <= now_ts
            and datetime.datetime.fromtimestamp(reg_start, ET).date() == today_et
        )
    else:
        mins = now_et.hour * 60 + now_et.minute
        in_session = now_et.weekday() < 5 and 570 <= mins < 960
        session_done_today = now_et.weekday() < 5 and mins >= 960
    rmt = meta.get("regularMarketTime")
    rmt_day = datetime.datetime.fromtimestamp(rmt, ET).date() if rmt else None
    pct = meta.get("regularMarketChangePercent")
    if in_session and rmt_day == today_et and pct is not None:
        return round(pct, 4), today_et, True
    stamps = resp.get("timestamp") or []
    closes = ((resp.get("indicators") or {}).get("quote") or [{}])[0].get("close") or []
    bars = []
    for ts, close in zip(stamps, closes):
        if close:
            bars.append((datetime.datetime.fromtimestamp(ts, ET), close))
    bars.sort(key=lambda x: x[0])
    if (
        in_session
        and len(bars) >= 2
        and bars[-1][0].date() == today_et
        and bars[-2][1]
    ):
        return round((bars[-1][1] / bars[-2][1] - 1) * 100, 4), today_et, True
    # Close mode: drop today's bar unless today's session already ended
    # (after the close it is the final close, 隔夜 from China).
    while bars and bars[-1][0].date() >= today_et and not session_done_today:
        bars.pop()
    if len(bars) < 2 or not bars[-2][1]:
        return None, None, False
    change = round((bars[-1][1] / bars[-2][1] - 1) * 100, 4)
    return change, bars[-1][0].date(), False

def us_group():
    items = [dict(s, changePct=None) for s in US_SECTORS]
    by_code = {i["code"]: i for i in items}
    results = {}
    symbols = ",".join(s["code"] for s in US_SECTORS)
    spark_error = None
    try:
        data = yahoo_json("https://query1.finance.yahoo.com/v7/finance/spark?symbols=%s&range=10d&interval=1d" % symbols)
        for entry in data.get("spark", {}).get("result") or []:
            code = entry.get("symbol")
            responses = entry.get("response") or []
            if code in by_code and responses:
                results[code] = us_change(responses[0])
    except Exception as e:
        spark_error = str(e)
    # Per-ticker chart fallback for anything the batch missed, in parallel.
    missing = [i["code"] for i in items if not (results.get(i["code"]) and results[i["code"]][0] is not None)]
    def fetch_chart(code):
        try:
            data = yahoo_json("https://query1.finance.yahoo.com/v8/finance/chart/%s?range=10d&interval=1d" % code)
            result = (data.get("chart", {}).get("result") or [None])[0]
            return us_change(result) if result else None
        except Exception:
            return None
    for code, change in parallel({c: (lambda c=c: fetch_chart(c)) for c in missing}).items():
        if change and change[0] is not None:
            results[code] = change
    intraday = any(v[2] for v in results.values() if v[0] is not None)
    trade_dates = []
    for code, (change, day, is_intraday) in results.items():
        if change is None:
            continue
        # Never mix a stale close tile into a 盘中 board.
        if intraday and not is_intraday:
            continue
        by_code[code]["changePct"] = change
        trade_dates.append(day)
    error = None
    if not trade_dates:
        error = "Yahoo Finance 美股 ETF 行情取数失败" + (("：" + spark_error) if spark_error else "。")
    elif any(i["changePct"] is None for i in items):
        error = "个别美股 ETF 未取到行情，显示为 --。"
    return {
        "mode": "intraday" if intraday else "close",
        "tradeDate": max(trade_dates).isoformat() if trade_dates else None,
        "source": "Yahoo Finance 公开行情（主题/板块 ETF 代理）",
        "error": error,
        "items": items,
    }

def safe_group(fn, source, sectors):
    try:
        return fn()
    except Exception as e:
        return {"mode": "close", "tradeDate": None, "source": source, "error": "板块取数失败：" + str(e), "items": [dict(s, changePct=None) for s in sectors]}

# Both markets in parallel when both are needed; a settled market is
# not fetched at all (FETCH_* flags from the server freshness check).
tasks = {}
if FETCH_A:
    tasks["aShare"] = lambda: safe_group(a_share_group, "同花顺金融数据 API（概念/行业指数日线）", A_SECTORS)
if FETCH_US:
    tasks["us"] = lambda: safe_group(us_group, "Yahoo Finance 公开行情（主题/板块 ETF 代理）", US_SECTORS)
payload = parallel(tasks)
save(payload)
print("saved", OUT)
`;
  const what =
    needs.aShare && needs.us
      ? "取热门板块涨跌：A股盘中（9:30-15:00）取今日涨跌、非盘中取上一交易日收盘（同花顺概念/行业指数日线），美股盘中（美东9:30-16:00）取今日涨跌、非盘中取隔夜收盘（Yahoo Finance 主题/板块 ETF）"
      : needs.aShare
        ? "只取A股热门板块涨跌（盘中9:30-15:00取今日涨跌、非盘中取上一交易日收盘，同花顺概念/行业指数日线）；美股板块已是最新收盘，用缓存，不用取"
        : "只取美股板块涨跌（盘中美东9:30-16:00取今日涨跌、非盘中取隔夜收盘，Yahoo Finance 主题/板块 ETF）；A股板块已是最新收盘，用缓存，不用取（省同花顺额度）";
  return `${taskPreamble(jobId, "saveSectorBoards", what)}\n${script}\`\`\``;
}

// Latest report period whose disclosure deadline has passed (Asia/Shanghai),
// then step back quarter by quarter as fallbacks.
function reportCandidates(): string[] {
  const parts = new Intl.DateTimeFormat("en-CA", {
    timeZone: "Asia/Shanghai",
    year: "numeric",
    month: "numeric",
  }).formatToParts(new Date());
  const year = Number(parts.find((p) => p.type === "year")?.value ?? 2026);
  const month = Number(parts.find((p) => p.type === "month")?.value ?? 1);
  let y = year;
  let q: number;
  if (month >= 11) q = 3;
  else if (month >= 9) q = 2;
  else if (month >= 5) q = 1;
  else if (month === 4) {
    y = year - 1;
    q = 4;
  } else {
    y = year - 1;
    q = 3;
  }
  const candidates: string[] = [];
  for (let i = 0; i < 6; i += 1) {
    candidates.push(`${y}-${q}`);
    q -= 1;
    if (q === 0) {
      q = 4;
      y -= 1;
    }
  }
  return candidates;
}

// Referenced in task messages; kept for documentation of the entry point.
void HELPER;
