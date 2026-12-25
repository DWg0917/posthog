/**
 * Auto-generated from the Django backend OpenAPI schema.
 * To modify these types, update the Django serializers or views, then run:
 *   hogli build:openapi
 * Questions or issues? #team-devex on Slack
 *
 * PostHog API - generated
 * OpenAPI spec version: 1.0.0
 */
export interface ProductFeatureApi {
    key: string
    name: string
    description: string
    unit: string | null
    limit: number | null
    note: string | null
    is_plan_default: boolean
}

export interface LocalProductApi {
    type: string
    name: string
    features: ProductFeatureApi[]
    usage_key?: string | null
    headline?: string | null
    description?: string
    screenshot_url?: string | null
    docs_url?: string
    subscribed?: boolean
    tiered?: boolean
    percentage_usage?: number
    current_amount_usd_before_addons?: string | null
    current_amount_usd?: string | null
    usage_limit?: number | null
    has_exceeded_limit?: boolean
    no_billing_limit?: boolean
    unit?: string | null
    display_unit?: string | null
    display_decimals?: number | null
    display_divisor?: number | null
    unit_amount_usd?: string | null
    contact_support?: boolean
    inclusion_only?: boolean
    /**
     * @minItems 0
     * @maxItems 0
     */
    plans?: unknown[]
    /**
     * @minItems 0
     * @maxItems 0
     */
    addons?: unknown[]
}

export type LocalProductsApi = LocalProductApi[]

export interface LocalOverviewApi {
    customer_id?: string
    has_active_subscription?: boolean
    subscription_level?: string
    /** @nullable */
    billing_plan?: string | null
    readonly products: LocalProductsApi
}

export interface LocalBillingProjectApi {
    readonly id: number
    readonly name: string
    readonly deleted: boolean
}

export interface PaginatedLocalBillingProjectListApi {
    count: number
    /** @nullable */
    next?: string | null
    /** @nullable */
    previous?: string | null
    results: LocalBillingProjectApi[]
}

export type LocalStatementApiEventsByTeam = { [key: string]: number }

export interface LocalStatementApi {
    organization_id: string
    start: string
    end_exclusive: string
    events_by_team: LocalStatementApiEventsByTeam
    events: number
    price_fen_per_million: number
    amount_fen: number
    currency: 'CNY'
}

export type LocalBillingListParams = {
    /**
     * Number of results to return per page.
     * @maximum 1000
     */
    limit?: number
    /**
     * The initial index from which to return the results.
     */
    offset?: number
}

export type LocalBillingStatementRetrieveParams = {
    /**
     * UTC month in YYYY-MM format.
     * @minLength 1
     * @pattern ^[0-9]{4}-(?:0[1-9]|1[0-2])$
     */
    month: string
}
