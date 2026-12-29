//+------------------------------------------------------------------+
//| WatcherEA.mq5                                                    |
//| Trade Signal Publisher: attaches to the MAIN account only       |
//|                                                                  |
//| Setup:                                                           |
//|   1. Compile and attach to ANY chart on the main MT5 terminal.   |
//|   2. In MT5: Tools > Options > Expert Advisors > Allow           |
//|      WebRequest for listed URL: add your Hub URL.               |
//|   3. Set InpHubURL to match your Hub's /signal endpoint.         |
//|                                                                  |
//| This EA has NO trading permissions: it only observes and sends  |
//| HTTP notifications to the Hub.                                   |
//+------------------------------------------------------------------+
#property copyright "Trade Replicator"
#property version   "1.50"
#property description "Main-account trade event publisher. Read-only: places no orders."
#property strict

//--- Input parameters
input string InpHubURL           = "http://127.0.0.1:5001/signal"; // Hub /signal endpoint
input int    InpHTTPTimeoutMs    = 5000;   // HTTP request timeout (ms)
input bool   InpReconcileOnStart = true;   // Send open positions to Hub on start
input int    InpReconcileDelayMs = 3000;   // Delay before reconcile (ms)
input bool   InpVerboseLog       = false;  // Verbose logging
input int    InpFlushMs          = 250;    // Signal queue flush interval (ms)
input int    InpMaxQueue         = 500;    // Max queued signals before dropping oldest
input int    InpMaxPerTick       = 5;      // Max sends per flush
input int    InpMaxSendRetries   = 8;      // Give up on a signal after N failed sends
input int    InpReconcileEveryMin = 5;     // Re-send full position snapshot every N minutes (0 = only on start)
input string InpHubToken         = "";     // Hub auth token (only needed if the Hub is on another machine)
input long   InpMainLogin        = 0;      // If set, refuse to run on any other MT5 login (0 = no check)

//--- Internal state
datetime g_reconcileDue = 0;
datetime g_nextPeriodicReconcile = 0;

//--- Last SL/TP/price sent per ticket. MT5 fires ORDER_UPDATE / POSITION
//    events that change nothing (e.g. the order moving to PLACED state);
//    without this each one became a pointless command on every clone.
string   g_sigKey[];
string   g_sigVal[];
long     g_seq          = 0;

//--- Outbound signal queue.
//    OnTradeTransaction only ever appends here; all HTTP happens in OnTimer.
//    WebRequest is synchronous and MT5 delivers trade transactions serially,
//    so sending inline could stall, and ultimately drop, trade events
//    exactly when the market is moving fastest.
string   g_queue[];
int      g_queueTries[];
datetime g_queueNext[];


// True while this EA is attached but the terminal is on another account.
bool   g_dormant = false;

//+------------------------------------------------------------------+
int OnInit()
{
    // If the terminal is switched to a clone account with this EA attached,
    // its copied trades would come back as "new main trades", so it must not
    // publish there. Go dormant rather than fail: INIT_FAILED makes MT5
    // REMOVE the EA from the chart, so on a machine with one terminal, where
    // the main and clone accounts are switched between, the EA would have to
    // be re-attached by hand every single time. Dormant means attached,
    // silent, and watching for the account to come back.
    if(!LoginMatches())
    {
        g_dormant = true;
        Alert("WatcherEA: this terminal is logged into ",
              AccountInfoInteger(ACCOUNT_LOGIN), " but InpMainLogin is ",
              InpMainLogin, ". Dormant until that account is active.");
        EventSetMillisecondTimer(InpFlushMs);
        return INIT_SUCCEEDED;
    }

    BeginWatching();
    EventSetMillisecondTimer(InpFlushMs);
    return INIT_SUCCEEDED;
}

//+------------------------------------------------------------------+
bool LoginMatches()
{
    return (InpMainLogin <= 0 || AccountInfoInteger(ACCOUNT_LOGIN) == InpMainLogin);
}

//+------------------------------------------------------------------+
//| Everything that should happen when this EA becomes active        |
//+------------------------------------------------------------------+
void BeginWatching()
{
    g_dormant = false;
    Print("WatcherEA v1.50 started. Hub: ", InpHubURL,
          " Login: ", AccountInfoInteger(ACCOUNT_LOGIN));
    if(InpReconcileOnStart)
        g_reconcileDue = TimeLocal() + (datetime)(InpReconcileDelayMs / 1000);
}

//+------------------------------------------------------------------+
void OnDeinit(const int reason)
{
    EventKillTimer();
}

//+------------------------------------------------------------------+
void OnTimer()
{
    // Dormant: do nothing but watch for the account being switched back.
    if(g_dormant)
    {
        if(!LoginMatches()) return;
        Print("WatcherEA: account ", AccountInfoInteger(ACCOUNT_LOGIN),
              " is active again. Resuming.");
        BeginWatching();
    }
    else if(!LoginMatches())
    {
        g_dormant = true;
        Print("WatcherEA: terminal switched to ", AccountInfoInteger(ACCOUNT_LOGIN),
              ". Going dormant, nothing will be published.");
        return;
    }

    bool periodic = (InpReconcileEveryMin > 0 && g_nextPeriodicReconcile > 0 &&
                     TimeLocal() >= g_nextPeriodicReconcile);
    if((g_reconcileDue > 0 && TimeLocal() >= g_reconcileDue) || periodic)
    {
        g_reconcileDue = 0;
        // BEGIN/END bracket the snapshot so the Hub can replace its picture
        // of the main account instead of accumulating stale positions.
        SendToHub(MarkerPayload("RECONCILE_BEGIN"));
        ReconcilePositions();
        ReconcilePendingOrders();
        SendToHub(MarkerPayload("RECONCILE_END"));
    }
    if(InpReconcileEveryMin > 0 && (periodic || g_nextPeriodicReconcile == 0))
        g_nextPeriodicReconcile = TimeLocal() + InpReconcileEveryMin * 60;

    FlushQueue();
}

//+------------------------------------------------------------------+
//| Core event dispatcher                                            |
//+------------------------------------------------------------------+
void OnTradeTransaction(const MqlTradeTransaction& trans,
                        const MqlTradeRequest&     request,
                        const MqlTradeResult&      result)
{
    switch(trans.type)
    {
        case TRADE_TRANSACTION_DEAL_ADD:
            HandleDealAdded(trans);
            break;

        case TRADE_TRANSACTION_ORDER_ADD:
            HandleOrderAdded(trans);
            break;

        case TRADE_TRANSACTION_ORDER_UPDATE:
            HandleOrderUpdated(trans);
            break;

        case TRADE_TRANSACTION_ORDER_DELETE:
            HandleOrderDeleted(trans);
            break;

        case TRADE_TRANSACTION_POSITION:
            HandlePositionChanged(trans);
            break;

        default:
            break;
    }
}

//+------------------------------------------------------------------+
//| New deal: position opened, partially closed, or fully closed     |
//+------------------------------------------------------------------+
void HandleDealAdded(const MqlTradeTransaction& trans)
{
    // History may not contain the deal yet: select to verify
    if(!HistoryDealSelect(trans.deal))
    {
        // Try requesting history for last 1 second
        HistorySelect(TimeCurrent() - 1, TimeCurrent() + 1);
        if(!HistoryDealSelect(trans.deal)) return;
    }

    long dealType  = HistoryDealGetInteger(trans.deal, DEAL_TYPE);
    long dealEntry = HistoryDealGetInteger(trans.deal, DEAL_ENTRY);

    // Only trade deals (skip balance, credit, bonus, commission, etc.)
    if(dealType != DEAL_TYPE_BUY && dealType != DEAL_TYPE_SELL)
        return;

    string symbol     = HistoryDealGetString(trans.deal, DEAL_SYMBOL);
    double volume     = HistoryDealGetDouble(trans.deal, DEAL_VOLUME);
    double price      = HistoryDealGetDouble(trans.deal, DEAL_PRICE);
    long   positionId = HistoryDealGetInteger(trans.deal, DEAL_POSITION_ID);
    string dealTicket = IntegerToString(trans.deal);
    string posTicket  = IntegerToString(positionId);
    string direction  = (dealType == DEAL_TYPE_BUY) ? "BUY" : "SELL";

    if(dealEntry == DEAL_ENTRY_IN || dealEntry == DEAL_ENTRY_INOUT)
    {
        // New position open (or reversal)
        double sl = 0.0, tp = 0.0;
        if(PositionSelectByTicket(positionId))
        {
            sl = PositionGetDouble(POSITION_SL);
            tp = PositionGetDouble(POSITION_TP);
        }

        RememberSig("P" + posTicket, SigOf(0.0, sl, tp));
        ForgetSig("O" + posTicket);   // if it came from a pending order
        string payload = BuildOpenPayload(
            "OPEN", symbol, direction, volume, price, sl, tp,
            posTicket, dealTicket, "MARKET"
        );
        SendToHub(payload);
    }
    else if(dealEntry == DEAL_ENTRY_OUT || dealEntry == DEAL_ENTRY_OUT_BY)
    {
        // Check whether the position is still open (partial close)
        bool stillOpen = PositionSelectByTicket(positionId);
        string eventType = stillOpen ? "PARTIAL_CLOSE" : "CLOSE";
        if(!stillOpen) ForgetSig("P" + posTicket);

        // The Hub needs the position's TOTAL size to compute what fraction
        // was closed; clones hold different sizes, so raw volume can't be
        // copied across. Omitting this made every partial close a no-op.
        double remainingVolume = stillOpen ? PositionGetDouble(POSITION_VOLUME) : 0.0;
        double totalVolume     = remainingVolume + volume;

        string payload = StringFormat(
            "{"
            "\"event_type\":\"%s\","
            "\"symbol\":\"%s\","
            "\"position_id\":\"%s\","
            "\"ticket_id\":\"%s\","
            "\"volume\":%.5f,"
            "\"remaining_volume\":%.5f,"
            "\"close_volume\":%.5f,"
            "\"close_price\":%.5f,"
            "\"timestamp\":\"%s\""
            "}",
            eventType, symbol, posTicket, dealTicket,
            totalVolume, remainingVolume, volume, price,
            TimeToString(TimeCurrent(), TIME_DATE | TIME_SECONDS)
        );
        SendToHub(payload);
    }
}

//+------------------------------------------------------------------+
//| New pending order placed                                         |
//+------------------------------------------------------------------+
void HandleOrderAdded(const MqlTradeTransaction& trans)
{
    if(!OrderSelect(trans.order)) return;

    long orderType = OrderGetInteger(ORDER_TYPE);
    // Market orders are handled through deal events
    if(orderType == ORDER_TYPE_BUY || orderType == ORDER_TYPE_SELL) return;

    string symbol  = OrderGetString(ORDER_SYMBOL);
    double volume  = OrderGetDouble(ORDER_VOLUME_CURRENT);
    double price   = OrderGetDouble(ORDER_PRICE_OPEN);
    double sl      = OrderGetDouble(ORDER_SL);
    double tp      = OrderGetDouble(ORDER_TP);
    string ticket  = IntegerToString(trans.order);
    double stopLimit = OrderGetDouble(ORDER_PRICE_STOPLIMIT);
    RememberSig("O" + ticket, SigOf(price, sl, tp));

    bool isBuy = (orderType == ORDER_TYPE_BUY_LIMIT  ||
                  orderType == ORDER_TYPE_BUY_STOP   ||
                  orderType == ORDER_TYPE_BUY_STOP_LIMIT);

    string payload = StringFormat(
        "{"
        "\"stoplimit_price\":%.5f,"
        "\"event_type\":\"PENDING_PLACE\","
        "\"symbol\":\"%s\","
        "\"direction\":\"%s\","
        "\"volume\":%.5f,"
        "\"entry_price\":%.5f,"
        "\"sl\":%.5f,"
        "\"tp\":%.5f,"
        "\"order_type\":\"%s\","
        "\"ticket_id\":\"%s\","
        "\"position_id\":\"0\","
        "\"timestamp\":\"%s\""
        "}",
        stopLimit,
        symbol,
        isBuy ? "BUY" : "SELL",
        volume, price, sl, tp,
        OrderTypeStr(orderType),
        ticket,
        TimeToString(TimeCurrent(), TIME_DATE | TIME_SECONDS)
    );
    SendToHub(payload);
}

//+------------------------------------------------------------------+
//| Pending order modified                                           |
//+------------------------------------------------------------------+
void HandleOrderUpdated(const MqlTradeTransaction& trans)
{
    if(!OrderSelect(trans.order)) return;

    long orderType = OrderGetInteger(ORDER_TYPE);
    if(orderType == ORDER_TYPE_BUY || orderType == ORDER_TYPE_SELL) return;

    string symbol  = OrderGetString(ORDER_SYMBOL);
    double price   = OrderGetDouble(ORDER_PRICE_OPEN);
    double sl      = OrderGetDouble(ORDER_SL);
    double tp      = OrderGetDouble(ORDER_TP);
    double volume  = OrderGetDouble(ORDER_VOLUME_CURRENT);
    string ticket  = IntegerToString(trans.order);

    if(!SigChanged("O" + ticket, SigOf(price, sl, tp))) return;

    bool isBuy = (orderType == ORDER_TYPE_BUY_LIMIT  ||
                  orderType == ORDER_TYPE_BUY_STOP   ||
                  orderType == ORDER_TYPE_BUY_STOP_LIMIT);

    string payload = StringFormat(
        "{"
        "\"event_type\":\"PENDING_MODIFY\","
        "\"symbol\":\"%s\","
        "\"direction\":\"%s\","
        "\"volume\":%.5f,"
        "\"entry_price\":%.5f,"
        "\"sl\":%.5f,"
        "\"tp\":%.5f,"
        "\"order_type\":\"%s\","
        "\"ticket_id\":\"%s\","
        "\"timestamp\":\"%s\""
        "}",
        symbol,
        isBuy ? "BUY" : "SELL",
        volume, price, sl, tp,
        OrderTypeStr(orderType),
        ticket,
        TimeToString(TimeCurrent(), TIME_DATE | TIME_SECONDS)
    );
    SendToHub(payload);
}

//+------------------------------------------------------------------+
//| Pending order cancelled or expired                               |
//+------------------------------------------------------------------+
void HandleOrderDeleted(const MqlTradeTransaction& trans)
{
    // Only send PENDING_CANCEL for cancellations/expiry, not fills.
    // Expired orders used to be ignored, leaving the clone's copy live forever.
    if(trans.order_state != ORDER_STATE_CANCELED &&
       trans.order_state != ORDER_STATE_EXPIRED &&
       trans.order_state != ORDER_STATE_REJECTED) return;
    // Market orders are deleted from the live list once filled; skip them.
    if(trans.order_type == ORDER_TYPE_BUY || trans.order_type == ORDER_TYPE_SELL) return;
    ForgetSig("O" + IntegerToString(trans.order));

    string symbol = trans.symbol;
    string ticket = IntegerToString(trans.order);

    string payload = StringFormat(
        "{"
        "\"event_type\":\"PENDING_CANCEL\","
        "\"symbol\":\"%s\","
        "\"ticket_id\":\"%s\","
        "\"timestamp\":\"%s\""
        "}",
        symbol, ticket,
        TimeToString(TimeCurrent(), TIME_DATE | TIME_SECONDS)
    );
    SendToHub(payload);
}

//+------------------------------------------------------------------+
//| Position SL/TP modified (no new deal, just position update)      |
//+------------------------------------------------------------------+
void HandlePositionChanged(const MqlTradeTransaction& trans)
{
    if(!PositionSelectByTicket(trans.position)) return;

    string symbol   = PositionGetString(POSITION_SYMBOL);
    double sl       = PositionGetDouble(POSITION_SL);
    double tp       = PositionGetDouble(POSITION_TP);
    double volume   = PositionGetDouble(POSITION_VOLUME);
    long   posType  = PositionGetInteger(POSITION_TYPE);
    string posTicket = IntegerToString(trans.position);

    if(!SigChanged("P" + posTicket, SigOf(0.0, sl, tp))) return;

    string payload = StringFormat(
        "{"
        "\"event_type\":\"MODIFY_SLTP\","
        "\"symbol\":\"%s\","
        "\"direction\":\"%s\","
        "\"volume\":%.5f,"
        "\"sl\":%.5f,"
        "\"tp\":%.5f,"
        "\"ticket_id\":\"%s\","
        "\"position_id\":\"%s\","
        "\"timestamp\":\"%s\""
        "}",
        symbol,
        (posType == POSITION_TYPE_BUY) ? "BUY" : "SELL",
        volume, sl, tp,
        posTicket, posTicket,
        TimeToString(TimeCurrent(), TIME_DATE | TIME_SECONDS)
    );
    SendToHub(payload);
}

//+------------------------------------------------------------------+
//| Send all open positions as RECONCILE events on startup           |
//+------------------------------------------------------------------+
void ReconcilePositions()
{
    int total = PositionsTotal();
    Print("Reconciling ", total, " open position(s)...");

    for(int i = 0; i < total; i++)
    {
        ulong ticket = PositionGetTicket(i);
        if(!PositionSelectByTicket(ticket)) continue;

        string symbol  = PositionGetString(POSITION_SYMBOL);
        double volume  = PositionGetDouble(POSITION_VOLUME);
        double price   = PositionGetDouble(POSITION_PRICE_OPEN);
        double sl      = PositionGetDouble(POSITION_SL);
        double tp      = PositionGetDouble(POSITION_TP);
        long   posType = PositionGetInteger(POSITION_TYPE);
        string posStr  = IntegerToString(ticket);

        RememberSig("P" + posStr, SigOf(0.0, sl, tp));
        string payload = BuildOpenPayload(
            "RECONCILE",
            symbol,
            (posType == POSITION_TYPE_BUY) ? "BUY" : "SELL",
            volume, price, sl, tp,
            posStr, posStr, "MARKET"
        );
        SendToHub(payload);
    }
}

//+------------------------------------------------------------------+
//| Send pending orders as RECONCILE on startup (informational)      |
//+------------------------------------------------------------------+
void ReconcilePendingOrders()
{
    int total = OrdersTotal();
    for(int i = 0; i < total; i++)
    {
        ulong ticket = OrderGetTicket(i);
        if(!OrderSelect(ticket)) continue;

        long orderType = OrderGetInteger(ORDER_TYPE);
        if(orderType == ORDER_TYPE_BUY || orderType == ORDER_TYPE_SELL) continue;

        bool isBuy = (orderType == ORDER_TYPE_BUY_LIMIT  ||
                      orderType == ORDER_TYPE_BUY_STOP   ||
                      orderType == ORDER_TYPE_BUY_STOP_LIMIT);

        string payload = StringFormat(
            "{"
            "\"event_type\":\"RECONCILE\","
            "\"symbol\":\"%s\","
            "\"direction\":\"%s\","
            "\"volume\":%.5f,"
            "\"entry_price\":%.5f,"
            "\"sl\":%.5f,"
            "\"tp\":%.5f,"
            "\"order_type\":\"%s\","
            "\"ticket_id\":\"%s\","
            "\"position_id\":\"0\","
            "\"timestamp\":\"%s\""
            "}",
            OrderGetString(ORDER_SYMBOL),
            isBuy ? "BUY" : "SELL",
            OrderGetDouble(ORDER_VOLUME_CURRENT),
            OrderGetDouble(ORDER_PRICE_OPEN),
            OrderGetDouble(ORDER_SL),
            OrderGetDouble(ORDER_TP),
            OrderTypeStr(orderType),
            IntegerToString(ticket),
            TimeToString(TimeCurrent(), TIME_DATE | TIME_SECONDS)
        );
        SendToHub(payload);
    }
}

//+------------------------------------------------------------------+
//| Build a generic OPEN-type payload                                |
//+------------------------------------------------------------------+
string BuildOpenPayload(const string eventType,
                         const string symbol,
                         const string direction,
                         double volume,
                         double entryPrice,
                         double sl,
                         double tp,
                         const string posTicket,
                         const string dealTicket,
                         const string orderType)
{
    return StringFormat(
        "{"
        "\"event_type\":\"%s\","
        "\"symbol\":\"%s\","
        "\"direction\":\"%s\","
        "\"volume\":%.5f,"
        "\"entry_price\":%.5f,"
        "\"sl\":%.5f,"
        "\"tp\":%.5f,"
        "\"order_type\":\"%s\","
        "\"ticket_id\":\"%s\","
        "\"position_id\":\"%s\","
        "\"timestamp\":\"%s\""
        "}",
        eventType, symbol, direction,
        volume, entryPrice, sl, tp,
        orderType, dealTicket, posTicket,
        TimeToString(TimeCurrent(), TIME_DATE | TIME_SECONDS)
    );
}

//+------------------------------------------------------------------+
//| Convert MQL5 order type enum to Hub string                       |
//+------------------------------------------------------------------+
string OrderTypeStr(long orderType)
{
    switch((int)orderType)
    {
        case ORDER_TYPE_BUY_LIMIT:        return "LIMIT";
        case ORDER_TYPE_SELL_LIMIT:       return "LIMIT";
        case ORDER_TYPE_BUY_STOP:         return "STOP";
        case ORDER_TYPE_SELL_STOP:        return "STOP";
        case ORDER_TYPE_BUY_STOP_LIMIT:   return "STOP_LIMIT";
        case ORDER_TYPE_SELL_STOP_LIMIT:  return "STOP_LIMIT";
        default:                          return "MARKET";
    }
}

//+------------------------------------------------------------------+
//| HTTP POST to Hub                                                 |
//+------------------------------------------------------------------+
void SendToHub(const string payload)
{
    // Enqueue only: never blocks the caller. Stamps a stable event_id that
    // is reused across retries so the Hub can discard duplicates instead of
    // opening a second position on every clone.
    string withId = payload;
    if(StringSubstr(withId, 0, 1) == "{")
        withId = "{\"event_id\":\"" + NextEventId() + "\"," + StringSubstr(withId, 1);

    int n = ArraySize(g_queue);

    if(n >= InpMaxQueue)
    {
        Print("WatcherEA: queue full (", n, "): dropping oldest signal");
        QueueRemoveAt(0);
        n = ArraySize(g_queue);
    }

    ArrayResize(g_queue,      n + 1);
    ArrayResize(g_queueTries, n + 1);
    ArrayResize(g_queueNext,  n + 1);
    g_queue[n]      = withId;
    g_queueTries[n] = 0;
    g_queueNext[n]  = 0;

    if(InpVerboseLog) Print("→ queued [", n + 1, "]: ", withId);
}

//+------------------------------------------------------------------+
//| Stable per-event id, generated once and reused on every retry     |
//+------------------------------------------------------------------+
string NextEventId()
{
    g_seq++;
    return StringFormat("%I64d-%I64d-%I64d",
                        AccountInfoInteger(ACCOUNT_LOGIN),
                        (long)TimeLocal(),
                        g_seq);
}

//+------------------------------------------------------------------+
void QueueRemoveAt(int idx)
{
    int n = ArraySize(g_queue);
    if(idx < 0 || idx >= n) return;
    for(int i = idx; i < n - 1; i++)
    {
        g_queue[i]      = g_queue[i + 1];
        g_queueTries[i] = g_queueTries[i + 1];
        g_queueNext[i]  = g_queueNext[i + 1];
    }
    ArrayResize(g_queue,      n - 1);
    ArrayResize(g_queueTries, n - 1);
    ArrayResize(g_queueNext,  n - 1);
}

//+------------------------------------------------------------------+
int BackoffSeconds(int attempt)
{
    if(attempt <= 1) return 1;
    if(attempt == 2) return 3;
    if(attempt == 3) return 10;
    if(attempt == 4) return 30;
    return 60;
}

//+------------------------------------------------------------------+
//| Drain the queue. Called from OnTimer only.                        |
//+------------------------------------------------------------------+
void FlushQueue()
{
    datetime now  = TimeLocal();
    int      i    = 0;
    int      sent = 0;

    while(i < ArraySize(g_queue) && sent < InpMaxPerTick)
    {
        if(g_queueNext[i] > now) { i++; continue; }

        if(PostSignal(g_queue[i]))
        {
            QueueRemoveAt(i);
            sent++;
            continue;
        }

        g_queueTries[i]++;

        if(g_queueTries[i] >= InpMaxSendRetries)
        {
            Print("WatcherEA: GIVING UP on signal after ", g_queueTries[i],
                  " failed sends: clones are now out of sync: ", g_queue[i]);
            QueueRemoveAt(i);
            continue;
        }

        int backoff = BackoffSeconds(g_queueTries[i]);
        g_queueNext[i] = now + backoff;
        Print("WatcherEA: send failed (attempt ", g_queueTries[i],
              "), retrying in ", backoff, "s. Queue depth ", ArraySize(g_queue));
        i++;
    }
}

//+------------------------------------------------------------------+
//| Single HTTP attempt. Returns true only on a 200.                  |
//+------------------------------------------------------------------+
bool PostSignal(const string payload)
{
    if(InpVerboseLog) Print("→ Hub: ", payload);

    char  post[];
    char  response[];
    string responseHeaders;
    int    len = StringLen(payload);

    ArrayResize(post, len);
    StringToCharArray(payload, post, 0, len, CP_UTF8);

    ResetLastError();
    string headers = "Content-Type: application/json\r\n";
    if(StringLen(InpHubToken) > 0) headers += "X-Hub-Token: " + InpHubToken + "\r\n";

    int httpCode = WebRequest(
        "POST",
        InpHubURL,
        headers,
        InpHTTPTimeoutMs,
        post,
        response,
        responseHeaders
    );

    if(httpCode == 200)
    {
        if(InpVerboseLog) Print("WatcherEA: Hub OK");
        return true;
    }

    if(httpCode == -1)
    {
        int err = GetLastError();
        Print("WatcherEA: WebRequest error ", err,
              ". Add ", InpHubURL, " to MT5 > Options > Expert Advisors > Allow WebRequest.");
    }
    else
    {
        Print("WatcherEA: Hub returned HTTP ", httpCode,
              " for event_type=", ExtractEventType(payload));
    }
    return false;   // caller re-queues with backoff
}

//+------------------------------------------------------------------+
//| Extract event_type from JSON string for error logging            |
//+------------------------------------------------------------------+
string ExtractEventType(const string json)
{
    int pos = StringFind(json, "\"event_type\":\"");
    if(pos < 0) return "unknown";
    int start = pos + 14;
    int end   = StringFind(json, "\"", start);
    if(end < 0) return "unknown";
    return StringSubstr(json, start, end - start);
}

//+------------------------------------------------------------------+
//| Reconcile bracket marker                                          |
//+------------------------------------------------------------------+
string MarkerPayload(const string eventType)
{
    return StringFormat(
        "{\"event_type\":\"%s\",\"symbol\":\"\",\"ticket_id\":\"%I64d\",\"timestamp\":\"%s\"}",
        eventType, (long)TimeLocal(),
        TimeToString(TimeCurrent(), TIME_DATE | TIME_SECONDS));
}

//+------------------------------------------------------------------+
//| Change detection for SL/TP/price updates                          |
//+------------------------------------------------------------------+
string SigOf(double price, double sl, double tp)
{
    return DoubleToString(price, 6) + "|" + DoubleToString(sl, 6) + "|" + DoubleToString(tp, 6);
}

int SigIndex(const string key)
{
    for(int i = 0; i < ArraySize(g_sigKey); i++)
        if(g_sigKey[i] == key) return i;
    return -1;
}

void RememberSig(const string key, const string val)
{
    int i = SigIndex(key);
    if(i < 0)
    {
        i = ArraySize(g_sigKey);
        if(i >= 2000) { ForgetSig(g_sigKey[0]); i = ArraySize(g_sigKey); }
        ArrayResize(g_sigKey, i + 1);
        ArrayResize(g_sigVal, i + 1);
        g_sigKey[i] = key;
    }
    g_sigVal[i] = val;
}

void ForgetSig(const string key)
{
    int i = SigIndex(key);
    if(i < 0) return;
    int n = ArraySize(g_sigKey);
    for(int k = i; k < n - 1; k++) { g_sigKey[k] = g_sigKey[k + 1]; g_sigVal[k] = g_sigVal[k + 1]; }
    ArrayResize(g_sigKey, n - 1);
    ArrayResize(g_sigVal, n - 1);
}

// True (and remembers the new value) if this differs from what was last sent.
bool SigChanged(const string key, const string val)
{
    int i = SigIndex(key);
    if(i >= 0 && g_sigVal[i] == val) return false;
    RememberSig(key, val);
    return true;
}
