import great_expectations as gx

from quality.rules.business_rules import REQUIRED_COLUMNS
from quality.rules.uniqueness import BUSINESS_KEYS


def build_expectations(table_name: str):

    expectations = []

    # Completeness

    for column in REQUIRED_COLUMNS[table_name]:

        expectations.append(
            gx.expectations.ExpectColumnValuesToNotBeNull(
                column=column
            )
        )

    # Uniqueness

    keys = BUSINESS_KEYS.get(table_name, [])

    if len(keys) == 1:

        expectations.append(
            gx.expectations.ExpectColumnValuesToBeUnique(
                column=keys[0]
            )
        )

    elif len(keys) > 1:

        expectations.append(
            gx.expectations.ExpectCompoundColumnsToBeUnique(
                column_list=keys
            )
        )

    # Business rules

    if table_name == "order_items":

        for column in ["price", "freight_value"]:

            expectations.append(
                gx.expectations.ExpectColumnValuesToBeBetween(
                    column=column,
                    min_value=0
                )
            )

    elif table_name == "order_payments":

        expectations.append(
            gx.expectations.ExpectColumnValuesToBeBetween(
                column="payment_value",
                min_value=0
            )
        )

    elif table_name == "order_reviews":

        expectations.append(
            gx.expectations.ExpectColumnValuesToBeBetween(
                column="review_score",
                min_value=1,
                max_value=5
            )
        )

    elif table_name == "orders":

        expectations.append(
            gx.expectations.ExpectColumnValuesToBeInSet(
                column="is_late",
                value_set=[0, 1]
            )
        )

    elif table_name == "geolocation":

        expectations.append(
            gx.expectations.ExpectColumnValuesToBeBetween(
                column="geolocation_lat",
                min_value=-90,
                max_value=90
            )
        )

        expectations.append(
            gx.expectations.ExpectColumnValuesToBeBetween(
                column="geolocation_lng",
                min_value=-180,
                max_value=180
            )
        )

    return expectations