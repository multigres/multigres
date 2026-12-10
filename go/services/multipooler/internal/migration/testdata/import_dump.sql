--
-- PostgreSQL database dump
--

\restrict KEY

-- Dumped from database version 17.11
-- Dumped by pg_dump version 17.11

SET statement_timeout = 0;
SET lock_timeout = 0;
SET idle_in_transaction_session_timeout = 0;
SET transaction_timeout = 0;
SET client_encoding = 'UTF8';
SET standard_conforming_strings = on;
SELECT pg_catalog.set_config('search_path', '', false);
SET check_function_bodies = false;
SET xmloption = content;
SET client_min_messages = warning;
SET row_security = off;

--
-- Name: app; Type: SCHEMA; Schema: -; Owner: alice
--

CREATE SCHEMA app;


ALTER SCHEMA app OWNER TO alice;

--
-- Name: SCHEMA app; Type: COMMENT; Schema: -; Owner: alice
--

COMMENT ON SCHEMA app IS 'the app';


--
-- Name: public; Type: SCHEMA; Schema: -; Owner: pg_database_owner
--

CREATE SCHEMA public;


ALTER SCHEMA public OWNER TO pg_database_owner;

--
-- Name: SCHEMA public; Type: COMMENT; Schema: -; Owner: pg_database_owner
--

COMMENT ON SCHEMA public IS 'pub';


--
-- Name: mood; Type: TYPE; Schema: app; Owner: postgres
--

CREATE TYPE app.mood AS ENUM (
    'a',
    'b'
);


ALTER TYPE app.mood OWNER TO postgres;

--
-- Name: r; Type: TYPE; Schema: app; Owner: postgres
--

CREATE TYPE app.r AS RANGE (
    subtype = integer,
    multirange_type_name = app.r_multirange
);


ALTER TYPE app.r OWNER TO postgres;

--
-- Name: f(integer); Type: FUNCTION; Schema: app; Owner: postgres
--

CREATE FUNCTION app.f(x integer) RETURNS integer
    LANGUAGE sql
    BEGIN ATOMIC
 SELECT
         CASE
             WHEN (x > 0) THEN 1
             ELSE 0
         END AS "case";
 SELECT x AS x;
END;


ALTER FUNCTION app.f(x integer) OWNER TO postgres;

--
-- Name: g(); Type: FUNCTION; Schema: app; Owner: postgres
--

CREATE FUNCTION app.g() RETURNS text
    LANGUAGE plpgsql
    AS $$ begin return 'a;b'; end $$;


ALTER FUNCTION app.g() OWNER TO postgres;

SET default_tablespace = '';

SET default_table_access_method = heap;

--
-- Name: items; Type: TABLE; Schema: app; Owner: postgres
--

CREATE TABLE app.items (
    id integer NOT NULL,
    m app.mood,
    note text,
    CONSTRAINT items_note_check CHECK ((note <> ';'::text))
);
ALTER TABLE ONLY app.items ALTER COLUMN note SET (n_distinct=5);


ALTER TABLE app.items OWNER TO postgres;

--
-- Name: items_id_seq; Type: SEQUENCE; Schema: app; Owner: postgres
--

CREATE SEQUENCE app.items_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


ALTER SEQUENCE app.items_id_seq OWNER TO postgres;

--
-- Name: items_id_seq; Type: SEQUENCE OWNED BY; Schema: app; Owner: postgres
--

ALTER SEQUENCE app.items_id_seq OWNED BY app.items.id;


--
-- Name: s; Type: SEQUENCE; Schema: app; Owner: postgres
--

CREATE SEQUENCE app.s
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


ALTER SEQUENCE app.s OWNER TO postgres;

--
-- Name: s; Type: SEQUENCE OWNED BY; Schema: app; Owner: postgres
--

ALTER SEQUENCE app.s OWNED BY app.items.note;


--
-- Name: v; Type: VIEW; Schema: app; Owner: postgres
--

CREATE VIEW app.v AS
 SELECT id
   FROM app.items;


ALTER VIEW app.v OWNER TO postgres;

--
-- Name: orders; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.orders (
    id integer,
    item integer
);


ALTER TABLE public.orders OWNER TO postgres;

--
-- Name: items id; Type: DEFAULT; Schema: app; Owner: postgres
--

ALTER TABLE ONLY app.items ALTER COLUMN id SET DEFAULT nextval('app.items_id_seq'::regclass);


--
-- Name: items items_pkey; Type: CONSTRAINT; Schema: app; Owner: postgres
--

ALTER TABLE ONLY app.items
    ADD CONSTRAINT items_pkey PRIMARY KEY (id);


--
-- Name: items_note_idx; Type: INDEX; Schema: app; Owner: postgres
--

CREATE INDEX items_note_idx ON app.items USING btree (note);


--
-- Name: v r; Type: RULE; Schema: app; Owner: postgres
--

CREATE RULE r AS
    ON INSERT TO app.v DO INSTEAD ( INSERT INTO app.items (id)
  VALUES (new.id);
 SELECT 1 AS "?column?";
);


--
-- Name: orders orders_item_fkey; Type: FK CONSTRAINT; Schema: public; Owner: postgres
--

ALTER TABLE ONLY public.orders
    ADD CONSTRAINT orders_item_fkey FOREIGN KEY (item) REFERENCES app.items(id);


--
-- Name: SCHEMA app; Type: ACL; Schema: -; Owner: alice
--

GRANT USAGE ON SCHEMA app TO bob;


--
-- Name: SCHEMA public; Type: ACL; Schema: -; Owner: pg_database_owner
--

GRANT USAGE ON SCHEMA public TO bob;


--
-- PostgreSQL database dump complete
--

\unrestrict KEY

