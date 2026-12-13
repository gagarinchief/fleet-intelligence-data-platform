CREATE TABLE work_orders(
 id text PRIMARY KEY, vehicle_id text NOT NULL, status text NOT NULL CHECK(status IN ('OPEN','DONE'))
);
ALTER TABLE work_orders REPLICA IDENTITY FULL;
CREATE PUBLICATION fleet_orders FOR TABLE work_orders;
