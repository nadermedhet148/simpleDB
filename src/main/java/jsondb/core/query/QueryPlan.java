package jsondb.core.query;

public class QueryPlan {
    private final FilterExpression filter;
    private final ProjectionSpec   projection;
    private final SortSpec         sort;
    private final int              limit;
    private final int              offset;

    public QueryPlan(FilterExpression filter, ProjectionSpec projection,
                     SortSpec sort, int limit, int offset) {
        this.filter     = filter;
        this.projection = projection;
        this.sort       = sort;
        this.limit      = limit;
        this.offset     = offset;
    }

    public FilterExpression getFilter()     { return filter; }
    public ProjectionSpec   getProjection() { return projection; }
    public SortSpec         getSort()       { return sort; }
    public int              getLimit()      { return limit; }
    public int              getOffset()     { return offset; }
}
