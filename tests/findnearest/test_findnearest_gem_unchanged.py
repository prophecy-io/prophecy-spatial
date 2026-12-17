import json

from gems.FindNearest import FindNearest


def test_dialog_builds_and_shows_the_expected_fields():
    dialog_json = json.dumps(FindNearest().dialog().json())
    for label in ["Source Centroid Column", "Target Centroid Column", "How many nearest points to find?",
                  "Maximum Distance", "Ignore 0 Distance Matches"]:
        assert label in dialog_json
    assert "renameMethod" not in dialog_json


def test_apply_with_typical_properties():
    gem = FindNearest()
    props = gem.FindNearestProperties(
        relation_name=["src_pts", "tgt_pts"],
        source_schema='[{"name": "id"}]',
        target_schema='[{"name": "id"}]',
        sourceColumnName="geom_src",
        destinationColumnName="geom_tgt",
        nearestPoints=3,
        maxDistance=50,
        units="kms",
        ignoreZeroDistance=True,
    )
    assert gem.apply(props) == (
        "{{ prophecy_spatial.FindNearest(['src_pts', 'tgt_pts'],"
        '[{"name": "id"}],[{"name": "id"}],'
        "'geom_src','geom_tgt','point','point',3,50,'kms',true) }}"
    )


def test_apply_with_default_properties():
    gem = FindNearest()
    assert gem.apply(gem.FindNearestProperties()) == (
        "{{ prophecy_spatial.FindNearest([],,,'','','point','point',1,20,'kms',false) }}"
    )
