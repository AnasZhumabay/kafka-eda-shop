-- Schema of order_db (PostgreSQL 16), dumped from the running database with pg_dump -s.
-- The services create it themselves on startup (see SCHEMA in services/*/main.py).
--
-- PostgreSQL database dump
--

--
-- Name: idempotency_keys; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.idempotency_keys (
    key text NOT NULL,
    order_id text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);

--
-- Name: orders; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.orders (
    id text NOT NULL,
    customer_id text NOT NULL,
    product_id text NOT NULL,
    quantity integer NOT NULL,
    total_amount numeric(12,2),
    status text NOT NULL,
    reason text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT orders_quantity_check CHECK ((quantity > 0))
)
PARTITION BY HASH (id);

--
-- Name: orders_p0; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.orders_p0 (
    id text NOT NULL,
    customer_id text NOT NULL,
    product_id text NOT NULL,
    quantity integer NOT NULL,
    total_amount numeric(12,2),
    status text NOT NULL,
    reason text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT orders_quantity_check CHECK ((quantity > 0))
);

--
-- Name: orders_p1; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.orders_p1 (
    id text NOT NULL,
    customer_id text NOT NULL,
    product_id text NOT NULL,
    quantity integer NOT NULL,
    total_amount numeric(12,2),
    status text NOT NULL,
    reason text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT orders_quantity_check CHECK ((quantity > 0))
);

--
-- Name: orders_p2; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.orders_p2 (
    id text NOT NULL,
    customer_id text NOT NULL,
    product_id text NOT NULL,
    quantity integer NOT NULL,
    total_amount numeric(12,2),
    status text NOT NULL,
    reason text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT orders_quantity_check CHECK ((quantity > 0))
);

--
-- Name: orders_p3; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.orders_p3 (
    id text NOT NULL,
    customer_id text NOT NULL,
    product_id text NOT NULL,
    quantity integer NOT NULL,
    total_amount numeric(12,2),
    status text NOT NULL,
    reason text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT orders_quantity_check CHECK ((quantity > 0))
);

--
-- Name: outbox; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.outbox (
    id bigint NOT NULL,
    topic text NOT NULL,
    key text NOT NULL,
    event_type text NOT NULL,
    payload bytea NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    published_at timestamp with time zone
);

--
-- Name: outbox_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

CREATE SEQUENCE public.outbox_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

--
-- Name: outbox_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: -
--

ALTER SEQUENCE public.outbox_id_seq OWNED BY public.outbox.id;

--
-- Name: processed_events; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.processed_events (
    event_id text NOT NULL,
    event_type text NOT NULL,
    processed_at timestamp with time zone DEFAULT now() NOT NULL
);

--
-- Name: orders_p0; Type: TABLE ATTACH; Schema: public; Owner: -
--

ALTER TABLE ONLY public.orders ATTACH PARTITION public.orders_p0 FOR VALUES WITH (modulus 4, remainder 0);

--
-- Name: orders_p1; Type: TABLE ATTACH; Schema: public; Owner: -
--

ALTER TABLE ONLY public.orders ATTACH PARTITION public.orders_p1 FOR VALUES WITH (modulus 4, remainder 1);

--
-- Name: orders_p2; Type: TABLE ATTACH; Schema: public; Owner: -
--

ALTER TABLE ONLY public.orders ATTACH PARTITION public.orders_p2 FOR VALUES WITH (modulus 4, remainder 2);

--
-- Name: orders_p3; Type: TABLE ATTACH; Schema: public; Owner: -
--

ALTER TABLE ONLY public.orders ATTACH PARTITION public.orders_p3 FOR VALUES WITH (modulus 4, remainder 3);

--
-- Name: outbox id; Type: DEFAULT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.outbox ALTER COLUMN id SET DEFAULT nextval('public.outbox_id_seq'::regclass);

--
-- Name: idempotency_keys idempotency_keys_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.idempotency_keys
    ADD CONSTRAINT idempotency_keys_pkey PRIMARY KEY (key);

--
-- Name: orders orders_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.orders
    ADD CONSTRAINT orders_pkey PRIMARY KEY (id);

--
-- Name: orders_p0 orders_p0_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.orders_p0
    ADD CONSTRAINT orders_p0_pkey PRIMARY KEY (id);

--
-- Name: orders_p1 orders_p1_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.orders_p1
    ADD CONSTRAINT orders_p1_pkey PRIMARY KEY (id);

--
-- Name: orders_p2 orders_p2_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.orders_p2
    ADD CONSTRAINT orders_p2_pkey PRIMARY KEY (id);

--
-- Name: orders_p3 orders_p3_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.orders_p3
    ADD CONSTRAINT orders_p3_pkey PRIMARY KEY (id);

--
-- Name: outbox outbox_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.outbox
    ADD CONSTRAINT outbox_pkey PRIMARY KEY (id);

--
-- Name: processed_events processed_events_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.processed_events
    ADD CONSTRAINT processed_events_pkey PRIMARY KEY (event_id);

--
-- Name: orders_customer_created_idx; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX orders_customer_created_idx ON ONLY public.orders USING btree (customer_id, created_at DESC);

--
-- Name: orders_p0_customer_id_created_at_idx; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX orders_p0_customer_id_created_at_idx ON public.orders_p0 USING btree (customer_id, created_at DESC);

--
-- Name: orders_p1_customer_id_created_at_idx; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX orders_p1_customer_id_created_at_idx ON public.orders_p1 USING btree (customer_id, created_at DESC);

--
-- Name: orders_p2_customer_id_created_at_idx; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX orders_p2_customer_id_created_at_idx ON public.orders_p2 USING btree (customer_id, created_at DESC);

--
-- Name: orders_p3_customer_id_created_at_idx; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX orders_p3_customer_id_created_at_idx ON public.orders_p3 USING btree (customer_id, created_at DESC);

--
-- Name: outbox_unpublished_idx; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX outbox_unpublished_idx ON public.outbox USING btree (id) WHERE (published_at IS NULL);

--
-- Name: orders_p0_customer_id_created_at_idx; Type: INDEX ATTACH; Schema: public; Owner: -
--

ALTER INDEX public.orders_customer_created_idx ATTACH PARTITION public.orders_p0_customer_id_created_at_idx;

--
-- Name: orders_p0_pkey; Type: INDEX ATTACH; Schema: public; Owner: -
--

ALTER INDEX public.orders_pkey ATTACH PARTITION public.orders_p0_pkey;

--
-- Name: orders_p1_customer_id_created_at_idx; Type: INDEX ATTACH; Schema: public; Owner: -
--

ALTER INDEX public.orders_customer_created_idx ATTACH PARTITION public.orders_p1_customer_id_created_at_idx;

--
-- Name: orders_p1_pkey; Type: INDEX ATTACH; Schema: public; Owner: -
--

ALTER INDEX public.orders_pkey ATTACH PARTITION public.orders_p1_pkey;

--
-- Name: orders_p2_customer_id_created_at_idx; Type: INDEX ATTACH; Schema: public; Owner: -
--

ALTER INDEX public.orders_customer_created_idx ATTACH PARTITION public.orders_p2_customer_id_created_at_idx;

--
-- Name: orders_p2_pkey; Type: INDEX ATTACH; Schema: public; Owner: -
--

ALTER INDEX public.orders_pkey ATTACH PARTITION public.orders_p2_pkey;

--
-- Name: orders_p3_customer_id_created_at_idx; Type: INDEX ATTACH; Schema: public; Owner: -
--

ALTER INDEX public.orders_customer_created_idx ATTACH PARTITION public.orders_p3_customer_id_created_at_idx;

--
-- Name: orders_p3_pkey; Type: INDEX ATTACH; Schema: public; Owner: -
--

ALTER INDEX public.orders_pkey ATTACH PARTITION public.orders_p3_pkey;

--
-- PostgreSQL database dump complete
--

