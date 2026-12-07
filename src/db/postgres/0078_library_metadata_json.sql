
-- Older catalog entries may hold incomplete metadata written by external providers.
-- A single such entry must not make a filtered library query fail.
CREATE FUNCTION library_metadata_json(value TEXT) RETURNS JSONB
LANGUAGE plpgsql IMMUTABLE STRICT AS $function$
BEGIN
    RETURN value::jsonb;
EXCEPTION WHEN data_exception THEN
    RETURN NULL;
END;
$function$;
