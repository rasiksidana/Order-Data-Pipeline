"""Compares the shop's database with the warehouse, so silent data loss can't go unnoticed."""

IN_SHOP = {
    "events": "SELECT count(*) FROM order_events WHERE created_at < %s",
    "orders": "SELECT count(*) FROM orders WHERE created_at < %s",
    "order value in paise": "SELECT coalesce(sum(total_paise), 0) FROM orders WHERE created_at < %s",
}
IN_WAREHOUSE = {
    "events": "SELECT count(*) FROM raw.order_events WHERE occurred_at < %s",
    "orders": "SELECT count(*) FROM marts.fct_orders WHERE placed_at < %s",
    "order value in paise": "SELECT coalesce(sum(total_inr * 100), 0) FROM marts.fct_orders WHERE placed_at < %s",
}


def compare(shop, warehouse, up_to):
    """Saves both sides of every measure and returns the ones that differ."""
    differences = []
    for measure, query in IN_SHOP.items():
        in_shop = shop.execute(query, (up_to,)).fetchone()[0]
        in_warehouse = warehouse.execute(IN_WAREHOUSE[measure], (up_to,)).fetchone()[0]
        warehouse.execute(
            "INSERT INTO raw.reconciliations (up_to, measure, in_shop, in_warehouse) VALUES (%s, %s, %s, %s)",
            (up_to, measure, in_shop, in_warehouse),
        )
        print(f"{measure}: {in_shop} in the shop, {in_warehouse} in the warehouse")
        if in_shop != in_warehouse:
            differences.append(f"{measure}: {in_shop} in the shop but {in_warehouse} in the warehouse")
    return differences
