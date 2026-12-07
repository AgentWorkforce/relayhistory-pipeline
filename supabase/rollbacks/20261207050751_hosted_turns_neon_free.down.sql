REVOKE SELECT (manifest_etag) ON sessions.session_index FROM bulls96_read_api;
DROP FUNCTION IF EXISTS sessions.session_neon_free_for(text,text);
