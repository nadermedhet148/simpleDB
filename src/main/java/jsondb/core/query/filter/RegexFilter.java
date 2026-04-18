package jsondb.core.query.filter;

import jsondb.core.model.Document;
import jsondb.core.query.FilterExpression;

import java.util.regex.Pattern;

public class RegexFilter implements FilterExpression {
    private final String field;
    private final Pattern pattern;

    public RegexFilter(String field, String regex) {
        this.field   = field;
        this.pattern = Pattern.compile(regex);
    }

    @Override
    public boolean matches(Document document) {
        var actual = document.get(field);
        if (actual == null || actual.isNull()) return false;
        return pattern.matcher(actual.asText()).matches();
    }
}
