-- Create the monthly partitions covering [from_month, to_month), skipping ones that exist.
CREATE OR REPLACE FUNCTION ensure_month_partitions(from_month date, to_month date)
RETURNS int LANGUAGE plpgsql AS $$
DECLARE
    m date := date_trunc('month', from_month);
    made int := 0;
    name text;
BEGIN
    WHILE m < to_month LOOP
        name := format('events_part_%s', to_char(m, 'YYYY_MM'));
        IF to_regclass(name) IS NULL THEN
            EXECUTE format('CREATE TABLE %I PARTITION OF events_part FOR VALUES FROM (%L) TO (%L)',
                           name, m, (m + interval '1 month')::date);
            made := made + 1;
        END IF;
        m := (m + interval '1 month')::date;
    END LOOP;
    RETURN made;
END $$;
