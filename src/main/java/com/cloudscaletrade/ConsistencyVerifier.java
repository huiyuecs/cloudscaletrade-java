package com.cloudscaletrade;

import java.math.BigDecimal;
import java.util.*;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.http.HttpStatus;

@Service
public class ConsistencyVerifier {
    private final JdbcTemplate db;
    public ConsistencyVerifier(JdbcTemplate db) { this.db=db; }
    @Transactional
    public Map<String,Object> verify(UUID account) {
        // Same account lock as settlement: all following reads see a stable financial state.
        var rows=db.queryForList("SELECT cash,reserved_cash FROM accounts WHERE id=? FOR UPDATE",account);
        if(rows.isEmpty()) throw new TradingException(HttpStatus.NOT_FOUND,"Account not found");
        var checks=new LinkedHashMap<String,Boolean>();
        checks.put("allOrdersSettled",count("SELECT count(*) FROM orders WHERE account_id=? AND status<>'SETTLED'",account)==0);
        checks.put("oneTradePerSettledOrder",count("SELECT count(*) FROM orders o WHERE account_id=? AND status='SETTLED' AND (SELECT count(*) FROM trades t WHERE t.order_id=o.id)<>1",account)==0);
        checks.put("oneLedgerEntryPerSettledOrder",count("SELECT count(*) FROM orders o WHERE account_id=? AND status='SETTLED' AND (SELECT count(*) FROM cash_ledger l WHERE l.order_id=o.id AND l.kind='TRADE')<>1",account)==0);
        checks.put("noUnexpectedTrades",count("SELECT count(*) FROM trades t JOIN orders o ON o.id=t.order_id WHERE o.account_id=? AND o.status<>'SETTLED'",account)==0);
        checks.put("noUnexpectedLedgerEntries",count("SELECT count(*) FROM cash_ledger l JOIN orders o ON o.id=l.order_id WHERE o.account_id=? AND (o.status<>'SETTLED' OR l.kind<>'TRADE')",account)==0);
        BigDecimal cash=(BigDecimal)rows.get(0).get("cash");
        BigDecimal total=db.queryForObject("SELECT coalesce(sum(cash_delta),0) FROM cash_ledger WHERE account_id=?",BigDecimal.class,account);
        checks.put("cashMatchesLedger",cash.compareTo(total)==0);
        checks.put("noReservedCash",((BigDecimal)rows.get(0).get("reserved_cash")).signum()==0);
        checks.put("noReservedShares",count("SELECT count(*) FROM positions WHERE account_id=? AND reserved_quantity<>0",account)==0);
        checks.put("positionsMatchLedger",count("SELECT count(*) FROM (SELECT symbol,quantity FROM positions WHERE account_id=?) p FULL JOIN (SELECT symbol,sum(quantity_delta) quantity FROM cash_ledger WHERE account_id=? AND symbol IS NOT NULL GROUP BY symbol) l USING(symbol) WHERE coalesce(p.quantity,0)<>coalesce(l.quantity,0)",account,account)==0);
        checks.put("tradeValuesMatchOrders",count("SELECT count(*) FROM trades t JOIN orders o ON o.id=t.order_id WHERE o.account_id=? AND (t.quantity<>o.quantity OR t.price<>o.execution_price)",account)==0);
        checks.put("ledgerValuesMatchTrades",count("SELECT count(*) FROM cash_ledger l JOIN orders o ON o.id=l.order_id JOIN trades t ON t.order_id=o.id WHERE o.account_id=? AND (l.cash_delta<>(CASE WHEN o.side='BUY' THEN -1 ELSE 1 END)*t.price*t.quantity OR l.quantity_delta<>(CASE WHEN o.side='BUY' THEN 1 ELSE -1 END)*t.quantity OR l.symbol IS DISTINCT FROM o.symbol)",account)==0);
        return Map.of("accountId",account,"passed",checks.values().stream().allMatch(Boolean::booleanValue),"checks",checks,
            "orders",count("SELECT count(*) FROM orders WHERE account_id=?",account),"cash",cash,"ledgerCash",total);
    }
    private long count(String sql,Object... args) { return db.queryForObject(sql,Long.class,args); }
}
