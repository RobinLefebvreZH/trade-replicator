//+------------------------------------------------------------------+
//| ExecutorEA.mq5                                                   |
//| Trade Command Executor: runs on each MT5 CLONE account          |
//|                                                                  |
//| Setup (per clone terminal):                                      |
//|   1. Compile and attach to ANY chart (preferably a 1-min chart). |
//|   2. Set InpAccountID to match the account ID in accounts.yaml. |
//|   3. Add InpHubBaseURL to MT5 > Options > Expert Advisors >     |
//|      Allow WebRequest for listed URL.                            |
//|   4. Enable "Allow automated trading" in EA settings.            |
//|   5. Start with InpDryRun=true to verify Hub connectivity before |
//|      enabling live trading.                                      |
//|                                                                  |
//| Lot sizing: if the Hub sends risk_amount + sl_pips, this EA     |
//| calculates the lot size using MT5's live SYMBOL_TRADE_TICK_VALUE |
//| (most accurate: reacts to live exchange rates).                 |
//+------------------------------------------------------------------+
#property copyright "Trade Replicator"
#property version   "1.70"
#property description "Clone account trade executor. Polls Hub for commands."
#property strict

#define EA_VERSION "1.70"

#include <Trade\Trade.mqh>
#include <Trade\PositionInfo.mqh>
#include <Trade\OrderInfo.mqh>

//--- Inputs
input string InpHubBaseURL     = "http://127.0.0.1:5001"; // Hub base URL (no trailing slash)
input string InpAccountID      = "mt5_demo_01";                      // Account ID (must match accounts.yaml)
input int    InpPollMs         = 1000;   // Poll interval (ms)
input int    InpHTTPTimeoutMs  = 5000;   // HTTP timeout (ms)
input bool   InpDryRun         = true;   // Dry run: log commands but place no orders
input int    InpMagicNumber    = 202506; // Magic number for orders placed by this EA
input int    InpSlippage       = 30;     // Max slippage in points
input bool   InpVerboseLog     = false;  // Verbose logging
input string InpHubToken       = "";     // Hub auth token (only needed if the Hub is on another machine)
input long   InpExpectedLogin  = 0;      // If set, refuse to run on any other MT5 login (0 = no check)
input bool   InpAllowNetting   = false;  // Allow running on a NETTING account (position tracking breaks there)
input double InpMarginBuffer   = 0.90;   // Use at most this share of free margin for one trade

//--- Globals
CTrade g_trade;
bool   g_initOk = false;

//--- Realised result of the close this command performed, read back from the
//    deal MT5 created. The Hub cannot derive profit, swap or commission on its
//    own, and without them there is no track record to show.
bool   g_haveDeal      = false;
double g_dealProfit    = 0.0;
double g_dealSwap      = 0.0;
double g_dealCommission= 0.0;
double g_dealClosePrice= 0.0;
double g_dealVolume    = 0.0;

void ResetDeal()
{
    g_haveDeal = false;
    g_dealProfit = 0.0; g_dealSwap = 0.0; g_dealCommission = 0.0;
    g_dealClosePrice = 0.0; g_dealVolume = 0.0;
}

//+------------------------------------------------------------------+
//| Read the deal the last trade request produced                    |
//+------------------------------------------------------------------+
void CaptureDeal()
{
    ulong deal = g_trade.ResultDeal();
    if(deal == 0) return;
    if(!HistoryDealSelect(deal))
    {
        // The deal may not be in the local history cache yet.
        HistorySelect(TimeCurrent() - 60, TimeCurrent() + 60);
        if(!HistoryDealSelect(deal)) return;
    }
    g_dealProfit     = HistoryDealGetDouble(deal, DEAL_PROFIT);
    g_dealSwap       = HistoryDealGetDouble(deal, DEAL_SWAP);
    g_dealCommission = HistoryDealGetDouble(deal, DEAL_COMMISSION);
    g_dealClosePrice = HistoryDealGetDouble(deal, DEAL_PRICE);
    g_dealVolume     = HistoryDealGetDouble(deal, DEAL_VOLUME);
    g_haveDeal       = true;
}


// True while this EA is attached but the terminal is on another account.
bool   g_dormant = false;

//+------------------------------------------------------------------+
int OnInit()
{
    if(StringLen(InpAccountID) == 0)
    {
        Alert("ExecutorEA: InpAccountID is empty. Set it to match your accounts.yaml entry.");
        return INIT_FAILED;
    }

    // Guard against the terminal being switched to another account with this
    // EA still attached: it would trade the wrong account.
    // Wrong account: dormant, not failed. See the note in WatcherEA: a failed
    // init removes the EA from the chart, which on a single-terminal setup
    // means re-attaching it after every account switch.
    if(!LoginMatches())
    {
        g_dormant = true;
        Alert("ExecutorEA: this terminal is logged into ",
              AccountInfoInteger(ACCOUNT_LOGIN), " but InpExpectedLogin is ",
              InpExpectedLogin, ". Dormant until that account is active.");
    }

    // On a netting account MT5 merges same-symbol trades into ONE position,
    // so per-copy tracking, partial closes and per-copy SL/TP cannot work.
    // Dormant rather than failed, for the same reason as the login guard: the
    // terminal may be switched to a hedging account a minute later.
    if(!g_dormant && !InpAllowNetting &&
       AccountInfoInteger(ACCOUNT_MARGIN_MODE) == ACCOUNT_MARGIN_MODE_RETAIL_NETTING)
    {
        g_dormant = true;
        Alert("ExecutorEA: this is a NETTING account. Copies cannot be tracked "
              "individually here: use a hedging account, or set InpAllowNetting.");
    }

    g_trade.SetExpertMagicNumber(InpMagicNumber);
    g_trade.SetDeviationInPoints(InpSlippage);
    // Filling mode is set per symbol before each trade (SetFillingFor);
    // a hard-coded FOK is rejected outright by many brokers (retcode 10030).
    g_trade.SetAsyncMode(false);

    EventSetMillisecondTimer(InpPollMs);
    g_initOk = true;

    if(g_dormant)
        return INIT_SUCCEEDED;      // attached and waiting, see the guards above

    Print("ExecutorEA v1.70 started.",
          " Account=", InpAccountID,
          " DryRun=", InpDryRun,
          " Hub=", InpHubBaseURL);

    return INIT_SUCCEEDED;
}

//+------------------------------------------------------------------+
void OnDeinit(const int reason)
{
    EventKillTimer();
}

//+------------------------------------------------------------------+
void OnTimer()
{
    if(!g_initOk) return;

    // Dormant: never poll, never trade, and wake up by itself when the
    // terminal is switched back to this account.
    if(g_dormant)
    {
        if(!LoginMatches() || !AccountTypeOk()) return;
        g_dormant = false;
        Print("ExecutorEA: account ", AccountInfoInteger(ACCOUNT_LOGIN),
              " is active again. Resuming.");
    }
    else if(!LoginMatches())
    {
        g_dormant = true;
        Print("ExecutorEA: terminal switched to ", AccountInfoInteger(ACCOUNT_LOGIN),
              ". Going dormant, no orders will be placed.");
        return;
    }

    PollHub();
}

//+------------------------------------------------------------------+
bool LoginMatches()
{
    return (InpExpectedLogin <= 0 ||
            AccountInfoInteger(ACCOUNT_LOGIN) == InpExpectedLogin);
}

//+------------------------------------------------------------------+
bool AccountTypeOk()
{
    return (InpAllowNetting ||
            AccountInfoInteger(ACCOUNT_MARGIN_MODE) != ACCOUNT_MARGIN_MODE_RETAIL_NETTING);
}

//+------------------------------------------------------------------+
//| Check-in to Hub and retrieve pending commands                    |
//+------------------------------------------------------------------+
void PollHub()
{
    double balance = AccountInfoDouble(ACCOUNT_BALANCE);
    double equity  = AccountInfoDouble(ACCOUNT_EQUITY);

    // dry_run travels with every check-in: an Executor that only logs looks
    // exactly like one that trades, and the dashboard has to be able to say so.
    // How far this broker's clock runs ahead of UTC. The Hub keys the daily
    // loss limit on the broker's day, not on the day of whatever machine it
    // runs on, so it has to be told what that offset is.
    int serverOffsetMin = (int)MathRound((double)(TimeTradeServer() - TimeGMT()) / 60.0);

    string body = StringFormat(
        "{\"balance\":%.2f,\"equity\":%.2f,\"account_id\":\"%s\",\"currency\":\"%s\","
        "\"login\":%I64d,\"dry_run\":%s,\"ea_version\":\"%s\","
        "\"server_offset_min\":%d}",
        balance, equity, InpAccountID,
        AccountInfoString(ACCOUNT_CURRENCY), AccountInfoInteger(ACCOUNT_LOGIN),
        InpDryRun ? "true" : "false", EA_VERSION, serverOffsetMin
    );

    string url = InpHubBaseURL + "/commands/" + InpAccountID + "/pending";

    char  post[];
    char  resp[];
    string respHeaders;
    int    len = StringLen(body);
    ArrayResize(post, len);
    StringToCharArray(body, post, 0, len, CP_UTF8);

    ResetLastError();
    int code = WebRequest(
        "POST", url,
        Headers(),
        InpHTTPTimeoutMs,
        post, resp, respHeaders
    );

    if(code == -1)
    {
        if(InpVerboseLog)
            Print("ExecutorEA: poll WebRequest error ", GetLastError());
        return;
    }
    if(code != 200)
    {
        if(InpVerboseLog) Print("ExecutorEA: Hub returned HTTP ", code, " on poll");
        return;
    }

    string json = CharArrayToString(resp, 0, WHOLE_ARRAY, CP_UTF8);
    if(StringLen(json) <= 2) return;  // Empty array

    ProcessCommandArray(json);
}

//+------------------------------------------------------------------+
//| Parse a JSON array and dispatch each command object              |
//+------------------------------------------------------------------+
void ProcessCommandArray(const string jsonArray)
{
    int depth    = 0;
    int objStart = -1;

    for(int i = 0; i < StringLen(jsonArray); i++)
    {
        ushort ch = StringGetCharacter(jsonArray, i);
        if(ch == '{')
        {
            if(depth == 0) objStart = i;
            depth++;
        }
        else if(ch == '}')
        {
            depth--;
            if(depth == 0 && objStart >= 0)
            {
                string cmdJson = StringSubstr(jsonArray, objStart, i - objStart + 1);
                DispatchCommand(cmdJson);
                objStart = -1;
            }
        }
    }
}

//+------------------------------------------------------------------+
//| Dispatch a single command JSON object                            |
//+------------------------------------------------------------------+
void DispatchCommand(const string j)
{
    long   cmdId       = ParseLong(j,   "id");
    string cmdType     = ParseStr(j,    "type");
    string symbol      = ParseStr(j,    "symbol");
    string direction   = ParseStr(j,    "direction");
    double volume      = ParseDbl(j,    "volume");
    double riskAmount  = ParseDbl(j,    "risk_amount");
    double slPips      = ParseDbl(j,    "sl_pips");
    double sl          = ParseDbl(j,    "sl");
    double tp          = ParseDbl(j,    "tp");
    double entryPrice  = ParseDbl(j,    "entry_price");
    double slDistance  = ParseDbl(j,    "sl_distance");
    double stopLimit   = ParseDbl(j,    "stoplimit_price");
    string mainTicket  = ParseStr(j,    "main_ticket");
    string hubTicket   = ParseStr(j,    "clone_ticket");
    string positionId  = ParseStr(j,    "position_id");
    string orderType   = ParseStr(j,    "order_type");

    // Use position_id as the canonical lookup key, fall back to main_ticket
    string lookupKey = (StringLen(positionId) > 0 && positionId != "0")
                       ? positionId : mainTicket;

    if(InpVerboseLog)
        Print("ExecutorEA: cmd=", cmdId, " type=", cmdType,
              " ", direction, " ", symbol,
              " vol=", DoubleToString(volume, 2),
              " riskAmt=", DoubleToString(riskAmount, 2),
              " slPips=", DoubleToString(slPips, 1));

    ResetDeal();
    if(StringLen(symbol) > 0) SymbolSelect(symbol, true);   // tick data needs Market Watch

    // Live brokers refuse stops placed closer to price than their stops/freeze
    // level (retcode 10016). Push such a stop out to the allowed distance and
    // size the trade on THAT distance, so the risk stays what was configured
    // instead of growing with the wider stop.
    if(cmdType == "OPEN" && sl > 0.0)
    {
        double ref = (direction == "BUY") ? SymbolInfoDouble(symbol, SYMBOL_ASK)
                                          : SymbolInfoDouble(symbol, SYMBOL_BID);
        double minDist = MinStopDistance(symbol);
        if(ref > 0.0 && minDist > 0.0 && MathAbs(ref - sl) < minDist)
        {
            double widened = (direction == "BUY") ? ref - minDist : ref + minDist;
            Print("ExecutorEA: SL ", DoubleToString(sl, _Digits), " is inside the broker's ",
                  DoubleToString(minDist, _Digits), " stop distance: moved to ",
                  DoubleToString(widened, _Digits), " and lots recomputed");
            sl = widened;
            slDistance = minDist;
            slPips = 0.0;              // slDistance is authoritative from here
        }
        if(tp > 0.0 && ref > 0.0 && minDist > 0.0 && MathAbs(ref - tp) < minDist)
            tp = (direction == "BUY") ? ref + minDist : ref - minDist;
    }

    // Resolve lot size: Hub sends volume=0 + risk_amount + sl_distance (price)
    if(volume <= 0.0 && riskAmount > 0.0 && (slDistance > 0.0 || slPips > 0.0))
        volume = CalcLots(symbol, slPips, slDistance, riskAmount);

    // Enforce the per-account caps from accounts.yaml. SnapLots() only ever
    // applied the broker's symbol limits, so max_lot was never honoured.
    double acctMaxLot = ParseDbl(j, "max_lot");
    if(acctMaxLot > 0.0 && volume > acctMaxLot)
    {
        Print("ExecutorEA: lot ", DoubleToString(volume, 2),
              " capped to account max_lot ", DoubleToString(acctMaxLot, 2));
        volume = acctMaxLot;
    }

    // A SYMBOL_CHECK places no order: it answers whether this broker offers
    // each symbol under the name the Hub would send, which is the usual reason
    // copies fail at a new broker.
    if(cmdType == "SYMBOL_CHECK")
    {
        DoSymbolCheck(cmdId, j);
        return;
    }

    double acctMinLot = ParseDbl(j, "min_lot");
    if(acctMinLot > 0.0 && volume > 0.0 && volume < acctMinLot &&
       (cmdType == "OPEN" || cmdType == "PENDING_PLACE"))
    {
        // Sizing landed under the account's own floor: skip rather than trade
        // a size that carries a different risk than configured.
        ReportResult(cmdId, false, "",
                     "Lot " + DoubleToString(volume, 2) +
                     " is below the account min_lot " + DoubleToString(acctMinLot, 2) +
                     ": skipped", 0.0);
        return;
    }

    bool   success     = false;
    string resultMsg   = "";
    // Start from the ticket the Hub already knows. Every Do* below overwrites
    // it with the ticket it actually acted on, and whatever is left is what
    // gets reported, so a close is never reported without a ticket.
    string cloneTicket = hubTicket;
    double closeVolume = 0.0;

    if(cmdType == "OPEN")
        success = DoOpen(symbol, direction, volume, sl, tp, lookupKey, cloneTicket, resultMsg);
    else if(cmdType == "CLOSE")
        success = DoClose(lookupKey, cloneTicket, resultMsg);
    else if(cmdType == "PARTIAL_CLOSE")
    {
        closeVolume = ParseDbl(j, "close_volume");
        success = DoPartialClose(lookupKey, cloneTicket, closeVolume, resultMsg);
    }
    else if(cmdType == "MODIFY_SLTP")
        success = DoModify(lookupKey, cloneTicket, sl, tp, resultMsg);
    else if(cmdType == "PENDING_PLACE")
        success = DoPending(symbol, direction, volume, entryPrice, stopLimit, sl, tp, orderType, lookupKey, cloneTicket, resultMsg);
    else if(cmdType == "PENDING_MODIFY")
        success = DoPendingModify(lookupKey, cloneTicket, entryPrice, sl, tp, resultMsg);
    else if(cmdType == "PENDING_CANCEL")
        success = DoPendingCancel(lookupKey, cloneTicket, resultMsg);
    else
        resultMsg = "Unknown command type: " + cmdType;

    // Report the size that was actually acted on: the fill for an open, the
    // closed portion for a partial close, 0 for everything else.
    double executedVolume = 0.0;
    if(cmdType == "OPEN" || cmdType == "PENDING_PLACE") executedVolume = volume;
    else if(cmdType == "PARTIAL_CLOSE")                 executedVolume = closeVolume;

    ReportResult(cmdId, success, cloneTicket, resultMsg, executedVolume);
}

//+------------------------------------------------------------------+
//| Answer a SYMBOL_CHECK: can this account trade these symbols?     |
//+------------------------------------------------------------------+
void DoSymbolCheck(long cmdId, string j)
{
    string list = ParseStrArray(j, "symbols");
    string names[];
    int n = StringSplit(list, StringGetCharacter(",", 0), names);

    string map = "";
    int missing = 0;
    for(int i = 0; i < n; i++)
    {
        string name = names[i];
        StringTrimLeft(name);
        StringTrimRight(name);
        if(StringLen(name) == 0) continue;

        bool ok = SymbolSelect(name, true);
        if(ok)
        {
            // Selecting succeeds for a name the server knows but does not
            // quote. A symbol with no tick size cannot be traded.
            double step = SymbolInfoDouble(name, SYMBOL_VOLUME_STEP);
            ok = (step > 0.0);
        }
        if(!ok) missing++;
        if(StringLen(map) > 0) map += ",";
        map += "\"" + name + "\":" + (ok ? "true" : "false");
    }

    string msg = (missing == 0)
        ? "All " + IntegerToString(n) + " symbol(s) available"
        : IntegerToString(missing) + " of " + IntegerToString(n) + " symbol(s) missing";

    // The check itself succeeded even when symbols are missing: the verdict
    // travels in the map, and a diagnostic must not look like a failed copy.
    ReportSymbolCheck(cmdId, map, msg, true);
}

//+------------------------------------------------------------------+
//| Report a symbol check back to the Hub                            |
//+------------------------------------------------------------------+
void ReportSymbolCheck(long cmdId, string map, string msg, bool ok)
{
    string url = InpHubBaseURL + "/commands/" + IntegerToString(cmdId) + "/result";
    string payload = StringFormat(
        "{\"status\":\"%s\",\"clone_ticket\":\"\",\"account_id\":\"%s\","
        "\"volume\":0.00,\"symbols\":{%s},\"message\":\"%s\"}",
        ok ? "SUCCESS" : "FAILED", InpAccountID, map, EscapeJson(msg)
    );

    char  post[];
    char  resp[];
    string respHeaders;
    int    len = StringLen(payload);
    ArrayResize(post, len);
    StringToCharArray(payload, post, 0, len, CP_UTF8);
    WebRequest("POST", url, Headers(), InpHTTPTimeoutMs, post, resp, respHeaders);
    Print("ExecutorEA: symbol check: ", msg);
}

//+------------------------------------------------------------------+
//| Open market position                                             |
//+------------------------------------------------------------------+
bool DoOpen(const string symbol,
             const string direction,
             double&       volume,
             double        sl,
             double        tp,
             const string mainTicket,
             string&       cloneTicket,
             string&       msg)
{
    // Idempotency: this command may be a re-send (lost result report, Hub
    // restart) or the master's pending order just filled and our copy of it
    // filled too. Either way the position already exists: don't open another.
    ulong existing = FindPosition(mainTicket, cloneTicket);
    if(existing != 0 && PositionSelectByTicket(existing))
    {
        volume      = PositionGetDouble(POSITION_VOLUME);
        cloneTicket = IntegerToString(existing);
        msg = "Already open (ticket " + cloneTicket + ")";
        return true;
    }

    // The master's pending order filled but ours hasn't: drop ours, go market.
    ulong pendingCopy = FindOrder(mainTicket, "");
    if(pendingCopy != 0 && !InpDryRun)
    {
        if(!g_trade.OrderDelete(pendingCopy))
        {
            msg = "Could not remove copied pending order before market open: " +
                  g_trade.ResultComment();
            return false;
        }
        if(OrderSelect(pendingCopy)) { msg = "Pending copy still present"; return false; }
    }

    volume = SnapLots(symbol, volume);
    if(volume <= 0.0)
    {
        msg = "Lot size below minimum: skipped";
        return false;
    }
    SetFillingFor(symbol);

    if(InpDryRun)
    {
        msg = "DRY_RUN OPEN " + direction + " " + DoubleToString(volume, 2) +
              " lots " + symbol + " SL=" + DoubleToString(sl, 5) +
              " TP=" + DoubleToString(tp, 5);
        Print("[DRY] ", msg);
        cloneTicket = "DRY";
        return true;
    }

    sl = NormPrice(symbol, sl);
    tp = NormPrice(symbol, tp);

    // A live account can simply not have the margin for a risk-sized copy.
    // Say so plainly instead of letting the broker return a bare retcode.
    double price  = (direction == "BUY") ? SymbolInfoDouble(symbol, SYMBOL_ASK)
                                         : SymbolInfoDouble(symbol, SYMBOL_BID);
    double needed = 0.0;
    if(OrderCalcMargin((direction == "BUY") ? ORDER_TYPE_BUY : ORDER_TYPE_SELL,
                       symbol, volume, price, needed))
    {
        double free = AccountInfoDouble(ACCOUNT_MARGIN_FREE);
        if(needed > free * InpMarginBuffer)
        {
            msg = StringFormat("Insufficient free margin for %.2f lots: needs %.2f, free %.2f",
                               volume, needed, free);
            return false;
        }
    }

    bool ok = (direction == "BUY")
              ? g_trade.Buy(volume,  symbol, 0, sl, tp, "R:" + mainTicket)
              : g_trade.Sell(volume, symbol, 0, sl, tp, "R:" + mainTicket);

    if(ok && (g_trade.ResultRetcode() == TRADE_RETCODE_DONE ||
              g_trade.ResultRetcode() == TRADE_RETCODE_PLACED))
    {
        // In MT5 the position ticket equals the opening order's ticket.
        cloneTicket = IntegerToString(g_trade.ResultOrder());
        msg = "Opened " + direction + " " + DoubleToString(volume, 2) +
              " lots. Ticket=" + cloneTicket;
        return true;
    }

    msg = "Open failed: " + IntegerToString(g_trade.ResultRetcode()) +
          " " + g_trade.ResultComment();
    return false;
}

//+------------------------------------------------------------------+
//| Close full position                                              |
//+------------------------------------------------------------------+
bool DoClose(const string mainTicket, string& cloneTicket, string& msg)
{
    ulong ticket = FindPosition(mainTicket, cloneTicket);
    if(ticket != 0) cloneTicket = IntegerToString(ticket);
    if(ticket == 0)
    {
        // Usually our own SL/TP already closed it, or this is a re-send.
        // Nothing left to close is the outcome the Hub asked for.
        msg = "Already closed (no open position for key=" + mainTicket + ")";
        return true;
    }
    if(PositionSelectByTicket(ticket)) SetFillingFor(PositionGetString(POSITION_SYMBOL));

    if(InpDryRun)
    {
        msg = "DRY_RUN CLOSE position " + IntegerToString(ticket);
        Print("[DRY] ", msg);
        return true;
    }

    if(g_trade.PositionClose(ticket))
    {
        CaptureDeal();
        msg = "Closed position " + IntegerToString(ticket) +
              (g_haveDeal ? " · net " + DoubleToString(g_dealProfit + g_dealSwap +
                                                       g_dealCommission, 2) : "");
        return true;
    }

    msg = "Close failed: " + IntegerToString(g_trade.ResultRetcode()) +
          " " + g_trade.ResultComment();
    return false;
}

//+------------------------------------------------------------------+
//| Partial close                                                    |
//+------------------------------------------------------------------+
bool DoPartialClose(const string mainTicket, string& cloneTicket,
                     double& closeVol, string& msg)
{
    ulong ticket = FindPosition(mainTicket, cloneTicket);
    if(ticket == 0)
    {
        msg = "Position not found for key=" + mainTicket;
        return false;
    }
    cloneTicket = IntegerToString(ticket);

    if(!PositionSelectByTicket(ticket)) { msg = "Cannot select position"; return false; }
    string sym    = PositionGetString(POSITION_SYMBOL);
    double posVol = PositionGetDouble(POSITION_VOLUME);
    SetFillingFor(sym);
    closeVol = SnapLots(sym, closeVol);
    if(closeVol <= 0.0)
    {
        closeVol = 0.0;
        msg = "Proportional close is below the minimum lot: position left unchanged";
        return true;
    }
    if(closeVol >= posVol)
    {
        closeVol = posVol;
        if(InpDryRun) { msg = "DRY_RUN full close via partial"; return true; }
        if(g_trade.PositionClose(ticket))
        {
            CaptureDeal();
            msg = "Closed whole position (partial >= size)";
            return true;
        }
        msg = "Close failed: " + IntegerToString(g_trade.ResultRetcode()) + " " + g_trade.ResultComment();
        return false;
    }

    if(InpDryRun)
    {
        msg = "DRY_RUN PARTIAL CLOSE " + DoubleToString(closeVol, 2) +
              " lots of position " + IntegerToString(ticket);
        Print("[DRY] ", msg);
        return true;
    }

    if(g_trade.PositionClosePartial(ticket, closeVol))
    {
        CaptureDeal();
        msg = "Partial close OK " + DoubleToString(closeVol, 2) + " lots" +
              (g_haveDeal ? " · net " + DoubleToString(g_dealProfit + g_dealSwap +
                                                       g_dealCommission, 2) : "");
        return true;
    }

    msg = "Partial close failed: " + IntegerToString(g_trade.ResultRetcode()) +
          " " + g_trade.ResultComment();
    return false;
}

//+------------------------------------------------------------------+
//| Modify SL/TP on position (or pending order)                     |
//+------------------------------------------------------------------+
bool DoModify(const string mainTicket, string& cloneTicket,
               double sl, double tp, string& msg)
{
    ulong posTicket = FindPosition(mainTicket, cloneTicket);
    if(posTicket != 0)
    {
        cloneTicket = IntegerToString(posTicket);
        if(PositionSelectByTicket(posTicket))
        {
            string sym = PositionGetString(POSITION_SYMBOL);
            sl = NormPrice(sym, sl);
            tp = NormPrice(sym, tp);
            if(SamePrice(sym, PositionGetDouble(POSITION_SL), sl) &&
               SamePrice(sym, PositionGetDouble(POSITION_TP), tp))
            {
                msg = "SL/TP already set: no change";
                return true;
            }
        }
        if(InpDryRun)
        {
            msg = "DRY_RUN MODIFY position " + IntegerToString(posTicket) +
                  " SL=" + DoubleToString(sl,5) + " TP=" + DoubleToString(tp,5);
            Print("[DRY] ", msg);
            return true;
        }

        if(g_trade.PositionModify(posTicket, sl, tp))
        {
            msg = "Modified SL=" + DoubleToString(sl,5) + " TP=" + DoubleToString(tp,5);
            return true;
        }
        msg = "Modify failed: " + IntegerToString(g_trade.ResultRetcode()) +
              " " + g_trade.ResultComment();
        return false;
    }

    // Try pending order
    ulong ordTicket = FindOrder(mainTicket, cloneTicket);
    if(ordTicket == 0)
    {
        msg = "Position/order not found for key=" + mainTicket;
        return false;
    }

    if(InpDryRun)
    {
        msg = "DRY_RUN MODIFY order " + IntegerToString(ordTicket);
        Print("[DRY] ", msg);
        return true;
    }

    if(!OrderSelect(ordTicket)) { msg = "Cannot select order"; return false; }
    double openPrice = OrderGetDouble(ORDER_PRICE_OPEN);
    if(g_trade.OrderModify(ordTicket, openPrice, sl, tp, 0, 0))
    {
        msg = "Order modified SL=" + DoubleToString(sl,5) + " TP=" + DoubleToString(tp,5);
        return true;
    }
    msg = "Order modify failed: " + g_trade.ResultComment();
    return false;
}

//+------------------------------------------------------------------+
//| Place pending order                                              |
//+------------------------------------------------------------------+
bool DoPending(const string symbol,
                const string direction,
                double        volume,
                double        price,
                double        stopLimit,
                double        sl,
                double        tp,
                const string orderType,
                const string mainTicket,
                string&       cloneTicket,
                string&       msg)
{
    if(FindOrder(mainTicket, "") != 0 || FindPosition(mainTicket, "") != 0)
    {
        msg = "Already placed";   // re-send of a command that already executed
        return true;
    }
    volume = SnapLots(symbol, volume);
    if(volume <= 0.0) { msg = "Lot size below minimum"; return false; }
    SetFillingFor(symbol);

    ENUM_ORDER_TYPE mt5Type;
    if(direction == "BUY")
    {
        if(orderType == "LIMIT")      mt5Type = ORDER_TYPE_BUY_LIMIT;
        else if(orderType == "STOP")  mt5Type = ORDER_TYPE_BUY_STOP;
        else                          mt5Type = ORDER_TYPE_BUY_STOP_LIMIT;
    }
    else
    {
        if(orderType == "LIMIT")      mt5Type = ORDER_TYPE_SELL_LIMIT;
        else if(orderType == "STOP")  mt5Type = ORDER_TYPE_SELL_STOP;
        else                          mt5Type = ORDER_TYPE_SELL_STOP_LIMIT;
    }

    if(InpDryRun)
    {
        msg = "DRY_RUN PENDING " + orderType + " " + direction + " " +
              DoubleToString(volume, 2) + " " + symbol +
              " @" + DoubleToString(price, 5);
        Print("[DRY] ", msg);
        cloneTicket = "DRY";
        return true;
    }

    // For stop-limit orders `price` is the stop trigger and stopLimit the
    // limit price; for every other type the limit-price field must be 0.
    bool isStopLimit = (mt5Type == ORDER_TYPE_BUY_STOP_LIMIT || mt5Type == ORDER_TYPE_SELL_STOP_LIMIT);
    if(isStopLimit && stopLimit <= 0.0) { msg = "Stop-limit order without limit price"; return false; }
    if(g_trade.OrderOpen(symbol, mt5Type, volume,
                          isStopLimit ? NormPrice(symbol, stopLimit) : 0.0,
                          NormPrice(symbol, price),
                          NormPrice(symbol, sl), NormPrice(symbol, tp),
                          ORDER_TIME_GTC, 0, "R:" + mainTicket))
    {
        cloneTicket = IntegerToString(g_trade.ResultOrder());
        msg = "Placed " + orderType + " order, ticket=" + cloneTicket;
        return true;
    }

    msg = "Pending order failed: " + IntegerToString(g_trade.ResultRetcode()) +
          " " + g_trade.ResultComment();
    return false;
}

//+------------------------------------------------------------------+
//| Modify pending order price/SL/TP                                |
//+------------------------------------------------------------------+
bool DoPendingModify(const string mainTicket, const string cloneTicket,
                      double price, double sl, double tp,
                      string& msg)
{
    ulong ticket = FindOrder(mainTicket, cloneTicket);
    if(ticket == 0) { msg = "Order not found for key=" + mainTicket; return false; }

    if(OrderSelect(ticket))
    {
        string sym = OrderGetString(ORDER_SYMBOL);
        price = NormPrice(sym, price); sl = NormPrice(sym, sl); tp = NormPrice(sym, tp);
        if(SamePrice(sym, OrderGetDouble(ORDER_PRICE_OPEN), price) &&
           SamePrice(sym, OrderGetDouble(ORDER_SL), sl) &&
           SamePrice(sym, OrderGetDouble(ORDER_TP), tp))
        {
            msg = "Order already matches: no change";
            return true;
        }
    }

    if(InpDryRun)
    {
        msg = "DRY_RUN MODIFY ORDER " + IntegerToString(ticket) +
              " price=" + DoubleToString(price,5);
        Print("[DRY] ", msg);
        return true;
    }

    if(g_trade.OrderModify(ticket, price, sl, tp, 0, 0))
    {
        msg = "Order modified @ " + DoubleToString(price, 5);
        return true;
    }
    msg = "Order modify failed: " + g_trade.ResultComment();
    return false;
}

//+------------------------------------------------------------------+
//| Cancel pending order                                             |
//+------------------------------------------------------------------+
bool DoPendingCancel(const string mainTicket, const string cloneTicket, string& msg)
{
    ulong ticket = FindOrder(mainTicket, cloneTicket);
    if(ticket == 0) { msg = "Already gone (no order for key=" + mainTicket + ")"; return true; }

    if(InpDryRun)
    {
        msg = "DRY_RUN CANCEL ORDER " + IntegerToString(ticket);
        Print("[DRY] ", msg);
        return true;
    }

    if(g_trade.OrderDelete(ticket))
    {
        msg = "Order cancelled: " + IntegerToString(ticket);
        return true;
    }
    msg = "Cancel failed: " + g_trade.ResultComment();
    return false;
}

//+------------------------------------------------------------------+
//| Calculate lot size from risk amount and SL distance in pips      |
//| Uses MT5 tick-value APIs for maximum accuracy                   |
//+------------------------------------------------------------------+
double CalcLots(const string symbol, double slPips, double slDistance, double riskAmount)
{
    double tickValue = SymbolInfoDouble(symbol, SYMBOL_TRADE_TICK_VALUE);
    double tickSize  = SymbolInfoDouble(symbol, SYMBOL_TRADE_TICK_SIZE);
    double point     = SymbolInfoDouble(symbol, SYMBOL_POINT);

    if(tickValue <= 0.0 || tickSize <= 0.0 || (slPips <= 0.0 && slDistance <= 0.0))
    {
        Print("ExecutorEA: CalcLots: missing tick data for ", symbol);
        return 0.0;
    }

    // Prefer the exact price distance from the Hub. The old pip->price
    // conversion (point*10) is only right for 5/3-digit FX symbols.
    double slPrice = slDistance;
    if(slPrice <= 0.0) slPrice = slPips * point * 10.0;
    double slTicks = slPrice / tickSize;

    double lots = riskAmount / (slTicks * tickValue);
    return NormalizeDouble(lots, 2);
}

//+------------------------------------------------------------------+
//| Round lots to valid step and enforce per-account limits          |
//+------------------------------------------------------------------+
double SnapLots(const string symbol, double lots)
{
    double step   = SymbolInfoDouble(symbol, SYMBOL_VOLUME_STEP);
    double minLot = SymbolInfoDouble(symbol, SYMBOL_VOLUME_MIN);
    double maxLot = SymbolInfoDouble(symbol, SYMBOL_VOLUME_MAX);

    if(step <= 0.0)   step   = 0.01;
    if(minLot <= 0.0) minLot = 0.01;

    lots = MathFloor(lots / step) * step;
    lots = NormalizeDouble(lots, 2);

    if(lots < minLot) return 0.0;                    // Below minimum: reject
    if(lots > maxLot) lots = NormalizeDouble(maxLot, 2);

    return lots;
}

//+------------------------------------------------------------------+
//| Smallest distance from price the broker accepts for SL/TP        |
//+------------------------------------------------------------------+
double MinStopDistance(const string symbol)
{
    long stops  = SymbolInfoInteger(symbol, SYMBOL_TRADE_STOPS_LEVEL);
    long freeze = SymbolInfoInteger(symbol, SYMBOL_TRADE_FREEZE_LEVEL);
    long level  = (stops > freeze) ? stops : freeze;
    if(level <= 0) return 0.0;
    return level * SymbolInfoDouble(symbol, SYMBOL_POINT);
}

//+------------------------------------------------------------------+
//| Find this copy's open position                                   |
//|                                                                  |
//| By the ticket the Hub recorded at open time first. The comment is |
//| only a fallback: many live brokers rewrite or strip comments, and |
//| on those the search by comment finds nothing at all.              |
//+------------------------------------------------------------------+
ulong FindPosition(const string mainTicket, const string cloneTicket)
{
    if(StringLen(cloneTicket) > 0 && cloneTicket != "0" && cloneTicket != "DRY")
    {
        ulong t = (ulong)StringToInteger(cloneTicket);
        if(t > 0 && PositionSelectByTicket(t) &&
           PositionGetInteger(POSITION_MAGIC) == InpMagicNumber)
            return t;
    }

    string needle = "R:" + mainTicket;
    int total = PositionsTotal();
    for(int i = 0; i < total; i++)
    {
        ulong ticket = PositionGetTicket(i);
        if(!PositionSelectByTicket(ticket)) continue;
        if(PositionGetInteger(POSITION_MAGIC) != InpMagicNumber) continue;
        if(PositionGetString(POSITION_COMMENT) == needle) return ticket;
    }
    return 0;
}

//+------------------------------------------------------------------+
//| Find this copy's pending order: same two-step lookup            |
//+------------------------------------------------------------------+
ulong FindOrder(const string mainTicket, const string cloneTicket)
{
    if(StringLen(cloneTicket) > 0 && cloneTicket != "0" && cloneTicket != "DRY")
    {
        ulong t = (ulong)StringToInteger(cloneTicket);
        if(t > 0 && OrderSelect(t) &&
           OrderGetInteger(ORDER_MAGIC) == InpMagicNumber)
            return t;
    }

    string needle = "R:" + mainTicket;
    int total = OrdersTotal();
    for(int i = 0; i < total; i++)
    {
        ulong ticket = OrderGetTicket(i);
        if(!OrderSelect(ticket)) continue;
        if(OrderGetInteger(ORDER_MAGIC) != InpMagicNumber) continue;
        if(OrderGetString(ORDER_COMMENT) == needle) return ticket;
    }
    return 0;
}

//+------------------------------------------------------------------+
//| Report execution result back to Hub                              |
//+------------------------------------------------------------------+
void ReportResult(long cmdId, bool success,
                   const string cloneTicket, const string msg,
                   double executedVolume)
{
    string statusStr = success ? "SUCCESS" : "FAILED";
    string url = InpHubBaseURL + "/commands/" + IntegerToString(cmdId) + "/result";

    // executedVolume is what this account actually filled. The Hub cannot
    // derive it (clone sizes differ from the master's) and without it every
    // proportional partial close fails.
    string realised = "";
    if(g_haveDeal)
        realised = StringFormat(
            ",\"profit\":%.2f,\"swap\":%.2f,\"commission\":%.2f,\"close_price\":%.5f",
            g_dealProfit, g_dealSwap, g_dealCommission, g_dealClosePrice);

    string payload = StringFormat(
        "{\"status\":\"%s\",\"clone_ticket\":\"%s\","
        "\"account_id\":\"%s\",\"volume\":%.2f%s,\"message\":\"%s\"}",
        statusStr, cloneTicket, InpAccountID, executedVolume, realised, EscapeJson(msg)
    );

    char  post[];
    char  resp[];
    string respHeaders;
    int    len = StringLen(payload);
    ArrayResize(post, len);
    StringToCharArray(payload, post, 0, len, CP_UTF8);

    // A lost report makes the Hub re-send the command after a timeout. Try
    // a few times; the Do* functions are idempotent as a second safety net.
    int code = -1;
    for(int attempt = 0; attempt < 3 && code != 200; attempt++)
    {
        if(attempt > 0) Sleep(500 * attempt);
        code = WebRequest("POST", url, Headers(), InpHTTPTimeoutMs, post, resp, respHeaders);
    }

    if(code != 200)
        Print("ExecutorEA: could not report result for cmd ", cmdId, " (HTTP ", code, ")");
}

//+------------------------------------------------------------------+
string Headers()
{
    string h = "Content-Type: application/json\r\n";
    if(StringLen(InpHubToken) > 0) h += "X-Hub-Token: " + InpHubToken + "\r\n";
    return h;
}

//+------------------------------------------------------------------+
//| Pick a filling mode the broker actually allows for this symbol   |
//+------------------------------------------------------------------+
void SetFillingFor(const string symbol)
{
    long modes = SymbolInfoInteger(symbol, SYMBOL_FILLING_MODE);
    if((modes & SYMBOL_FILLING_FOK) != 0)      g_trade.SetTypeFilling(ORDER_FILLING_FOK);
    else if((modes & SYMBOL_FILLING_IOC) != 0) g_trade.SetTypeFilling(ORDER_FILLING_IOC);
    else                                        g_trade.SetTypeFilling(ORDER_FILLING_RETURN);
}

double NormPrice(const string symbol, double price)
{
    if(price <= 0.0) return 0.0;
    return NormalizeDouble(price, (int)SymbolInfoInteger(symbol, SYMBOL_DIGITS));
}

bool SamePrice(const string symbol, double a, double b)
{
    double pt = SymbolInfoDouble(symbol, SYMBOL_POINT);
    if(pt <= 0.0) pt = 0.00001;
    return MathAbs(a - b) < pt / 2.0;
}

//+------------------------------------------------------------------+
//| Escape a string for embedding inside a JSON string literal       |
//+------------------------------------------------------------------+
string EscapeJson(const string s)
{
    string r = s;
    StringReplace(r, "\\", "\\\\");
    StringReplace(r, "\"", "\\\"");
    StringReplace(r, "\n", "\\n");
    StringReplace(r, "\r", "\\r");
    return r;
}

//+------------------------------------------------------------------+
//| JSON helpers: parse flat key:"value" and key:number             |
//+------------------------------------------------------------------+
double ParseDbl(const string json, const string key)
{
    string search = "\"" + key + "\":";
    int pos = StringFind(json, search);
    if(pos < 0) return 0.0;

    int start = pos + StringLen(search);
    while(start < StringLen(json) && StringGetCharacter(json, start) == ' ') start++;

    // Handle null
    if(StringSubstr(json, start, 4) == "null") return 0.0;

    int end = start;
    while(end < StringLen(json))
    {
        ushort ch = StringGetCharacter(json, end);
        if(ch == ',' || ch == '}' || ch == ']') break;
        end++;
    }
    return StringToDouble(StringSubstr(json, start, end - start));
}

long ParseLong(const string json, const string key)
{
    return (long)ParseDbl(json, key);
}

//+------------------------------------------------------------------+
//| Read a JSON array of strings as one comma-separated string       |
//+------------------------------------------------------------------+
string ParseStrArray(string json, string key)
{
    string search = "\"" + key + "\":[";
    int pos = StringFind(json, search);
    if(pos < 0) return "";

    int start = pos + StringLen(search);
    int end   = StringFind(json, "]", start);
    if(end < 0) return "";

    string body = StringSubstr(json, start, end - start);
    StringReplace(body, "\"", "");
    StringReplace(body, " ", "");
    return body;
}

string ParseStr(const string json, const string key)
{
    string search = "\"" + key + "\":\"";
    int pos = StringFind(json, search);
    if(pos < 0) return "";

    int start = pos + StringLen(search);
    int end   = StringFind(json, "\"", start);
    if(end < 0) return "";
    return StringSubstr(json, start, end - start);
}
