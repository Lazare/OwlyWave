runs once the tables hold rows; the group ratios that the partial forms need are learned from plain
aggregations of the tables, run before the queries. In the last rounds, emptied inputs raise the
largest learned ratios, so some partial aggregations are no longer chosen: the results must still
agree.
# The learning is off on empty tables: a ratio over an empty input is learned as 1 (groups and
# rows are counted as at least 1), and the partial forms use the largest learned ratio.
stmt("set batch_cardinality_feedback_learning = true")
