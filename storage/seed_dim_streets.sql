-- Load the reference CSV after the tables are created on first startup.
INSERT INTO urbanflow.dim_streets
    (street_id, region_id, region_name, street_name, free_flow_speed, road_capacity)
SELECT
    street_id,
    region_id,
    region_name,
    street_name,
    free_flow_speed,
    road_capacity
FROM file(
    'urbanflow_dim_streets.csv',
    'CSVWithNames',
    'street_id UInt32, region_id UInt8, region_name String, street_name String, free_flow_speed Float32, road_capacity UInt32'
)
SETTINGS input_format_with_names_use_header = 1;
