from datacustomcode.deploy import describe_supported_signatures


def test_describe_supported_signatures(tmp_path):
    entrypoint = tmp_path / "entrypoint.py"
    chunk_pair = (
        "SearchIndexChunkingV1Request/SearchIndexChunkingV1Response "
        "for use_in_feature: SearchIndexChunking"
    )
    kh_pair = (
        "KnowledgeHarmonizationPostProcessingV1Request/"
        "KnowledgeHarmonizationPostProcessingV1Response "
        "for use_in_feature: KnowledgeHarmonizationPostProcessing"
    )
    scorer_pair = (
        "AgentforceScorerV1Request/AgentforceScorerV1Response "
        "for use_in_feature: AgentforceScorer"
    )
    all_pairs = f"{chunk_pair} or {kh_pair} or {scorer_pair}"

    def describe(request_type, response_type):
        entrypoint.write_text(
            f"def function(request: {request_type}, runtime)"
            f" -> {response_type}:\n    pass\n"
        )
        return describe_supported_signatures(str(entrypoint))

    # A recognised request or response narrows the hint to its own feature
    assert describe("SearchIndexChunkingV1Request", "dict") == chunk_pair
    assert describe("dict", "SearchIndexChunkingV1Response") == chunk_pair
    assert describe("KnowledgeHarmonizationPostProcessingV1Request", "dict") == kh_pair
    assert (
        describe("dict", "KnowledgeHarmonizationPostProcessingV1Response") == kh_pair
    )
    assert describe("AgentforceScorerV1Request", "dict") == scorer_pair
    assert describe("dict", "AgentforceScorerV1Response") == scorer_pair
    # Types from two different features match neither, so list every pair
    assert (
        describe("SearchIndexChunkingV1Request", "AgentforceScorerV1Response")
        == all_pairs
    )
    # Unrecognised types fall back to listing every supported pair
    assert describe("dict", "dict") == all_pairs
