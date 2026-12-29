CREATE TYPE @extschema@._s3_uri_1 AS (bucket text, file_path text, region text);
CREATE TYPE @extschema@._aws_credentials_1 AS (access_key text, secret_key text, session_token text);
CREATE TYPE @extschema@._lambda_function_arn_1 AS (function_name text, region text);

CREATE FUNCTION @extschema@.create_s3_uri(bucket text, file_path text, region text DEFAULT NULL)
RETURNS @extschema@._s3_uri_1 LANGUAGE sql IMMUTABLE AS
$$ SELECT ROW(bucket, file_path, region)::@extschema@._s3_uri_1 $$;

CREATE FUNCTION @extschema@.create_aws_credentials(access_key text, secret_key text, session_token text DEFAULT '')
RETURNS @extschema@._aws_credentials_1 LANGUAGE sql IMMUTABLE AS
$$ SELECT ROW(access_key, secret_key, session_token)::@extschema@._aws_credentials_1 $$;

CREATE FUNCTION @extschema@.create_lambda_function_arn(function_name text, region text DEFAULT NULL)
RETURNS @extschema@._lambda_function_arn_1 LANGUAGE sql IMMUTABLE AS
$$ SELECT ROW(function_name, region)::@extschema@._lambda_function_arn_1 $$;

CREATE FUNCTION @extschema@._urlenc(v text, keep_slash boolean DEFAULT false) RETURNS text
LANGUAGE sql IMMUTABLE AS $$
  SELECT coalesce(string_agg(CASE
    WHEN b BETWEEN 48 AND 57 OR b BETWEEN 65 AND 90 OR b BETWEEN 97 AND 122 OR b IN (45, 46, 95, 126)
      OR (keep_slash AND b = 47) THEN chr(b)
    ELSE '%' || lpad(to_hex(b), 2, '0') END, '' ORDER BY i), '')
  FROM (SELECT i, get_byte(convert_to(v, 'UTF8'), i) AS b
        FROM generate_series(0, octet_length(convert_to(v, 'UTF8')) - 1) AS i) s
$$;

CREATE FUNCTION @extschema@._b64(v text) RETURNS text LANGUAGE sql IMMUTABLE AS
$$ SELECT replace(encode(convert_to(v, 'UTF8'), 'base64'), E'\n', '') $$;

CREATE FUNCTION @extschema@._unb64(v text) RETURNS text LANGUAGE sql IMMUTABLE AS
$$ SELECT convert_from(decode(v, 'base64'), 'UTF8') $$;

CREATE FUNCTION @extschema@._call(p_method text, p_path text, p_headers text DEFAULT '', p_body text DEFAULT NULL)
RETURNS TABLE (status int, executed_version text, log_result text, function_error text, content_length text, body text)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $fn$
DECLARE
  cmd text;
  tbl text := 'gs_call_' || replace(gen_random_uuid()::text, '-', '');
BEGIN
  EXECUTE format('CREATE TEMP TABLE pg_temp.%I (status int, v text, l text, e text, n text, b text) ON COMMIT DROP', tbl);
  cmd := 'perl -e "$GS_AWS_HELPER" json ' || p_method || ' ' || quote_literal(p_path) || ' ' ||
         quote_literal(p_headers) || ' ' || quote_literal(coalesce(p_body, ''));
  EXECUTE format('COPY pg_temp.%I FROM PROGRAM %L', tbl, cmd);
  RETURN QUERY EXECUTE format(
    'SELECT o.status, @extschema@._unb64(o.v), @extschema@._unb64(o.l), @extschema@._unb64(o.e), '
    || '@extschema@._unb64(o.n), o.b FROM pg_temp.%I o', tbl);
  EXECUTE format('DROP TABLE pg_temp.%I', tbl);
END
$fn$;

CREATE FUNCTION @extschema@._check(feature text, has_credentials boolean) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $fn$
DECLARE
  r record;
BEGIN
  SELECT * INTO r FROM @extschema@._call('POST', '/auth/' || feature || '?cred=' || has_credentials::int);
  IF r.status = 403 THEN
    RAISE EXCEPTION '%', @extschema@._unb64(r.body) USING ERRCODE = '42501';
  ELSIF r.status <> 200 THEN
    RAISE EXCEPTION 'aws callout failed with HTTP %: %', r.status, @extschema@._unb64(r.body);
  END IF;
END
$fn$;

CREATE FUNCTION @extschema@._copy_options(p_options text, p_default text) RETURNS text
LANGUAGE plpgsql IMMUTABLE SET search_path = pg_catalog, pg_temp AS $fn$
DECLARE
  o text := btrim(coalesce(nullif(btrim(p_options), ''), p_default));
  inner_opts text;
  opt constant text := '(format|delimiter|null|header|quote|escape|encoding)(\s+(''([^'']|'''')*''|[A-Za-z0-9_]+))?';
BEGIN
  inner_opts := CASE WHEN o ~ '^\(.*\)$' THEN btrim(substr(o, 2, length(o) - 2)) ELSE o END;
  IF position(chr(92) in o) > 0 OR inner_opts !~* ('^' || opt || '(\s*,\s*' || opt || ')*$') THEN
    RAISE EXCEPTION 'invalid COPY options: %', o USING ERRCODE = '22023';
  END IF;
  RETURN '(' || inner_opts || ')';
END
$fn$;

DO $gs$
DECLARE
  f regprocedure;
BEGIN
  FOR f IN
    SELECT p.oid::regprocedure FROM pg_proc p
    JOIN pg_depend d ON d.objid = p.oid AND d.classid = 'pg_proc'::regclass AND d.deptype = 'e'
    JOIN pg_extension e ON e.oid = d.refobjid WHERE e.extname = 'aws_commons'
  LOOP
    EXECUTE format('REVOKE EXECUTE ON FUNCTION %s FROM PUBLIC', f);
    EXECUTE format('GRANT EXECUTE ON FUNCTION %s TO %I', f, current_user);
  END LOOP;
END
$gs$;
