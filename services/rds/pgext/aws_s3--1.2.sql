CREATE FUNCTION @extschema@._import_stage(relid oid, columns text[], options text,
                                          bucket text, file_path text, has_credentials boolean)
RETURNS bigint LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $fn$
DECLARE
  path text := '/s3/' || aws_commons._urlenc(bucket) || '/' || aws_commons._urlenc(file_path, true);
  opts text := aws_commons._copy_options(options, '(format text)');
  cols text := '';
  sel text := '*';
  found text[];
  head record;
BEGIN
  PERFORM aws_commons._check('s3Import', has_credentials);
  SELECT * INTO head FROM aws_commons._call('HEAD', path);
  IF head.status = 404 THEN
    RAISE EXCEPTION 'The specified key does not exist: s3://%/%', bucket, file_path USING ERRCODE = '58030';
  ELSIF head.status <> 200 THEN
    RAISE EXCEPTION 'HTTP %. Permission denied. Check bucket or provided credentials as they may no longer be valid.',
      head.status USING ERRCODE = '42501';
  END IF;
  IF columns IS NOT NULL THEN
    found := ARRAY(SELECT quote_ident(a.attname)
                   FROM unnest(columns) WITH ORDINALITY AS c(name, ord)
                   JOIN pg_attribute a ON a.attrelid = relid AND a.attname = c.name
                                      AND a.attnum > 0 AND NOT a.attisdropped
                   ORDER BY c.ord);
    IF cardinality(found) <> cardinality(columns) THEN
      RAISE EXCEPTION 'column list does not match the columns of the target table' USING ERRCODE = '42703';
    END IF;
    sel := array_to_string(found, ', ');
    cols := '(' || sel || ')';
  END IF;
  DROP TABLE IF EXISTS pg_temp.gs_import_stage;
  EXECUTE format('CREATE TEMP TABLE pg_temp.gs_import_stage AS SELECT %s FROM %s WITH NO DATA', sel, relid::regclass);
  GRANT SELECT ON pg_temp.gs_import_stage TO PUBLIC;
  EXECUTE format('COPY pg_temp.gs_import_stage %s FROM PROGRAM %L WITH %s', cols,
                 'perl -e "$GS_AWS_HELPER" raw GET ' || quote_literal(path), opts);
  RETURN head.content_length::bigint;
END
$fn$;

CREATE FUNCTION @extschema@._import(table_name text, column_list text, options text,
                                    bucket text, file_path text, has_credentials boolean)
RETURNS text LANGUAGE plpgsql AS $fn$
DECLARE
  relid oid := table_name::regclass::oid;
  columns text[];
  col_sql text := '';
  sel_sql text := '*';
  bytes bigint;
  n bigint;
BEGIN
  IF nullif(btrim(column_list), '') IS NOT NULL THEN
    columns := ARRAY(SELECT btrim(btrim(c), '"') FROM unnest(string_to_array(column_list, ',')) AS c);
    sel_sql := (SELECT string_agg(quote_ident(c), ', ') FROM unnest(columns) AS c);
    col_sql := '(' || sel_sql || ')';
  END IF;
  bytes := @extschema@._import_stage(relid, columns, options, bucket, file_path, has_credentials);
  EXECUTE format('INSERT INTO %s %s SELECT %s FROM pg_temp.gs_import_stage', relid::regclass, col_sql, sel_sql);
  GET DIAGNOSTICS n = ROW_COUNT;
  RETURN format('%s rows imported into relation "%s" from file %s of %s bytes', n, table_name, file_path, bytes);
END
$fn$;

CREATE FUNCTION @extschema@.table_import_from_s3(table_name text, column_list text, options text,
                                                 bucket text, file_path text, region text)
RETURNS text LANGUAGE sql AS
$$ SELECT @extschema@._import(table_name, column_list, options, bucket, file_path, false) $$;

CREATE FUNCTION @extschema@.table_import_from_s3(table_name text, column_list text, options text,
                                                 bucket text, file_path text, region text,
                                                 access_key text, secret_key text, session_token text)
RETURNS text LANGUAGE sql AS
$$ SELECT @extschema@._import(table_name, column_list, options, bucket, file_path, true) $$;

CREATE FUNCTION @extschema@.table_import_from_s3(table_name text, column_list text, options text,
                                                 s3_info aws_commons._s3_uri_1)
RETURNS text LANGUAGE sql AS
$$ SELECT @extschema@._import(table_name, column_list, options, s3_info.bucket, s3_info.file_path, false) $$;

CREATE FUNCTION @extschema@.table_import_from_s3(table_name text, column_list text, options text,
                                                 s3_info aws_commons._s3_uri_1,
                                                 credentials aws_commons._aws_credentials_1)
RETURNS text LANGUAGE sql AS
$$ SELECT @extschema@._import(table_name, column_list, options, s3_info.bucket, s3_info.file_path, true) $$;

CREATE FUNCTION @extschema@._export_stage(bucket text, file_path text, options text, has_credentials boolean)
RETURNS TABLE (rows_uploaded bigint, files_uploaded bigint, bytes_uploaded bigint)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $fn$
DECLARE
  path text := '/s3/' || aws_commons._urlenc(bucket) || '/' || aws_commons._urlenc(file_path, true);
  n bigint;
  head record;
BEGIN
  PERFORM aws_commons._check('s3Export', has_credentials);
  EXECUTE format('COPY pg_temp.gs_export_data TO PROGRAM %L WITH %s',
                 'perl -e "$GS_AWS_HELPER" raw PUT ' || quote_literal(path),
                 aws_commons._copy_options(options, 'format text'));
  GET DIAGNOSTICS n = ROW_COUNT;
  SELECT * INTO head FROM aws_commons._call('HEAD', path);
  IF head.status <> 200 THEN
    RAISE EXCEPTION 'export to s3://%/% failed: HTTP %', bucket, file_path, head.status;
  END IF;
  RETURN QUERY SELECT n, 1::bigint, head.content_length::bigint;
END
$fn$;

CREATE FUNCTION @extschema@._export(query text, bucket text, file_path text, options text, has_credentials boolean)
RETURNS TABLE (rows_uploaded bigint, files_uploaded bigint, bytes_uploaded bigint)
LANGUAGE plpgsql AS $fn$
BEGIN
  DROP TABLE IF EXISTS pg_temp.gs_export_data;
  EXECUTE 'CREATE TEMP TABLE pg_temp.gs_export_data AS ' || query;
  RETURN QUERY SELECT * FROM @extschema@._export_stage(bucket, file_path, options, has_credentials);
  DROP TABLE IF EXISTS pg_temp.gs_export_data;
END
$fn$;

CREATE FUNCTION @extschema@.query_export_to_s3(query text, bucket text, file_path text,
                                               region text DEFAULT NULL, options text DEFAULT NULL,
                                               kms_key text DEFAULT NULL)
RETURNS TABLE (rows_uploaded bigint, files_uploaded bigint, bytes_uploaded bigint)
LANGUAGE sql AS
$$ SELECT * FROM @extschema@._export(query, bucket, file_path, options, false) $$;

CREATE FUNCTION @extschema@.query_export_to_s3(query text, s3_info aws_commons._s3_uri_1,
                                               options text DEFAULT NULL, kms_key text DEFAULT NULL)
RETURNS TABLE (rows_uploaded bigint, files_uploaded bigint, bytes_uploaded bigint)
LANGUAGE sql AS
$$ SELECT * FROM @extschema@._export(query, s3_info.bucket, s3_info.file_path, options, false) $$;

DO $gs$
DECLARE
  f regprocedure;
BEGIN
  FOR f IN
    SELECT p.oid::regprocedure FROM pg_proc p
    JOIN pg_depend d ON d.objid = p.oid AND d.classid = 'pg_proc'::regclass AND d.deptype = 'e'
    JOIN pg_extension e ON e.oid = d.refobjid WHERE e.extname = 'aws_s3'
  LOOP
    EXECUTE format('REVOKE EXECUTE ON FUNCTION %s FROM PUBLIC', f);
    EXECUTE format('GRANT EXECUTE ON FUNCTION %s TO %I', f, current_user);
    IF (SELECT NOT prosecdef AND proname IN ('_import', '_export') FROM pg_proc WHERE oid = f) THEN
      EXECUTE format('GRANT EXECUTE ON FUNCTION %s TO PUBLIC', f);
    END IF;
  END LOOP;
END
$gs$;
