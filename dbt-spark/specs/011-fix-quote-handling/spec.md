# Feature Specification: Correct Quote and Backtick Handling

**Feature Branch**: `feature/dbt-spark-tblproperties-v2`

**Created**: 2026-12-04

**Status**: Draft

**Input**: User description: "Use the information in this conversation specifically related to quote and backtick parsing, handling, and escaping in dbt-spark."

## User Scenarios & Testing *(mandatory)*

### User Story 1 - Refer to the intended identifier (Priority: P1)

As an analytics engineer, I can use supported table, view, column, and function names containing punctuation without the adapter changing the name or treating part of it as another identifier.

**Why this priority**: Incorrect escaping can prevent a model from running or cause it to reference the wrong object. The previously observed double escaping must remain fixed when shared adapter dependencies change.

**Independent Test**: Create and reference objects with punctuation in their names, inspect the resulting names, and compare their data with equivalent objects using simple names.

**Acceptance Scenarios**:

1. **Given** a raw identifier containing one or more backticks, **When** a quoted reference is produced and used, **Then** the reference resolves to the original name with exactly the original number of embedded backticks.
2. **Given** identifiers containing apostrophes, double quotes, commas, spaces, or periods, **When** quoting is enabled, **Then** the characters remain part of the intended identifier and the reference resolves successfully.
3. **Given** a qualified name whose individual components contain punctuation, **When** the model is built or its metadata is listed, **Then** the component boundaries and original names remain distinct and correct.
4. **Given** the same raw name used as a column, relation, or supported function identifier, **When** the adapter produces a quoted reference, **Then** each applicable reference follows the same identifier semantics without duplicate escaping.
5. **Given** a supported shared adapter dependency update, **When** these scenarios are repeated, **Then** identifier names and query results remain unchanged.

---

### User Story 2 - Preserve descriptions and property text (Priority: P1)

As an analytics engineer, I can save descriptions and table properties containing quotes, backslashes, and punctuation, and retrieve the exact text I entered.

**Why this priority**: The review found that backslashes could become control characters and that property keys containing apostrophes were not handled safely. Metadata must not be corrupted by formatting.

**Independent Test**: Create, update, retrieve, and remove descriptions and properties containing representative punctuation, comparing stored keys and values character for character with the inputs.

**Acceptance Scenarios**:

1. **Given** a table or column description containing apostrophes, double quotes, commas, or backticks, **When** documentation is persisted on creation and later updated, **Then** the retrieved description matches the input exactly.
2. **Given** text containing literal backslash-n, backslash-t, repeated backslashes, or a backslash immediately before an apostrophe, **When** it is persisted, **Then** it remains literal text rather than becoming control characters or causing a parsing error.
3. **Given** a supported property key and value containing quotes or backslashes, **When** properties are created, synchronized, or removed, **Then** only the exact intended property is affected and unrelated properties remain unchanged.
4. **Given** an empty description or empty supported property value, **When** it is written or updated, **Then** it is preserved as empty text rather than omitted or changed to another value.

---

### User Story 3 - Run models with punctuation in comments (Priority: P1)

As a model author, I can write ordinary explanatory comments containing apostrophes and commas without changing whether my model runs or what it returns.

**Why this priority**: Regression testing found that a final line comment without a newline consumed part of a generated statement and broke table and incremental creation.

**Independent Test**: Build equivalent commented and uncommented models as tables, views, incremental models, and ephemeral models, then compare their results on initial and subsequent runs.

**Acceptance Scenarios**:

1. **Given** line comments containing an apostrophe, commas, or both, **When** the model is built, **Then** the model returns the same rows and column names as its uncommented equivalent.
2. **Given** multiline block comments or comments between selected expressions containing quotes and commas, **When** the model is built, **Then** comments do not change expression boundaries or results.
3. **Given** a model ending with a line comment and no final newline, **When** a table or incremental model is created, **Then** creation succeeds and generated statement boundaries remain outside the comment.
4. **Given** a commented ephemeral model referenced by another model, **When** the downstream model runs, **Then** its data matches the equivalent model without comments.
5. **Given** each of these comment forms, **When** the initial build and a second run complete, **Then** the expected rows are preserved, including the configured incremental behavior.

---

### User Story 4 - Preserve text in writer settings (Priority: P2)

As an author of Python or streaming models, I can configure supported property values, writer options, and paths containing punctuation without breaking the model or changing the supplied text.

**Why this priority**: The review reproduced invalid generated model code for a property value containing double quotes. Supported configuration text must not be treated as executable syntax.

**Independent Test**: Build models with punctuation in supported settings and verify both successful execution and the exact values delivered to the writer or stored in metadata.

**Acceptance Scenarios**:

1. **Given** a property value such as `say "hello"`, **When** a streaming or supported fallback writer creates its table, **Then** model execution succeeds and the writer receives that exact value.
2. **Given** supported property keys, option keys and values, or path settings containing apostrophes, double quotes, backticks, backslashes, or permitted newlines, **When** the model runs, **Then** the configuration retains the exact input characters.
3. **Given** settings containing text that resembles code or a statement delimiter, **When** the model runs, **Then** the text is handled only as the configured value and does not add another operation.

---

### User Story 5 - Partition by the intended column (Priority: P2)

As an analytics engineer, I can partition a supported Python or streaming model by a quoted column name without losing embedded characters or changing a single name into a nested path.

**Why this priority**: The review showed that a column named a-backtick-b was rendered as `ab`, which selects the wrong column or causes a missing-column failure.

**Independent Test**: Create a model with punctuation-bearing partition columns, inspect the resulting partition metadata, and verify that the configured column identity is preserved on a subsequent run.

**Acceptance Scenarios**:

1. **Given** a quoted column name containing an embedded backtick, **When** identity partitioning is configured, **Then** the partition references that original column rather than a name with backticks removed.
2. **Given** a quoted column containing a period, **When** it is used in identity partitioning or a supported transform, **Then** it remains a single column name rather than being interpreted as a nested path.
3. **Given** a supported partition transform using a quoted name containing commas, spaces, or backticks, **When** the model runs, **Then** the correct column and transform are recorded in metadata.
4. **Given** an invalid quoted identifier or unsupported partition expression, **When** configuration is validated, **Then** the model fails with a relevant explanation before changing the existing target's schema or partition configuration.

### Edge Cases

- One, repeated, leading, or trailing embedded quote characters in raw identifiers; delimiters in quoted configuration expressions are distinct from characters in raw names.
- A qualified relation with a period inside one quoted component, and a nested column path whose components are separately quoted.
- Literal backslash-n and backslash-t versus actual newline and tab characters; odd and even numbers of backslashes before a quote.
- Property keys requiring escaping during both creation and removal; empty values and Unicode text adjacent to punctuation.
- Comments before a query, within its projection list, across multiple lines, or at the end without a newline; text resembling a closing parenthesis inside a comment.
- Apostrophes and commas in actual data values adjacent to commented expressions.
- A quoted partition column containing both an embedded backtick and a comma, or a period that must not become a path separator.
- Explicitly disabled identifier quoting, malformed quoted partition expressions, and unsupported configuration settings.

## Requirements *(mandatory)*

### Functional Requirements

- **FR-001**: The adapter MUST preserve the exact raw identity of supported punctuation-bearing identifiers when quoting is enabled, including repeated embedded backticks. Acceptance: User Story 1 scenarios 1, 2, and 4.
- **FR-002**: The adapter MUST preserve boundaries between qualified relation components and nested column path components without splitting a quoted component at its internal punctuation. Acceptance: User Story 1 scenario 3 and User Story 5 scenario 2.
- **FR-003**: The adapter MUST continue honoring existing explicit quote policies; this feature MUST NOT silently enable quoting for names whose quoting is disabled. Acceptance: compare enabled and disabled policy behavior with the current documented policy.
- **FR-004**: Supported descriptions, property keys, and property values MUST retain their original characters across create, update, retrieval, and removal operations. Acceptance: User Story 2 scenarios 1 through 4.
- **FR-005**: Literal backslashes MUST NOT be discarded, converted into control characters, or combined with quotes in a way that changes a supplied string's meaning. Actual permitted control characters MUST remain distinguishable from their literal escape-like text. Acceptance: User Story 2 scenario 2 and User Story 4 scenario 2.
- **FR-006**: Supported configuration strings MUST remain data throughout model execution; their contents MUST NOT break generated model statements or introduce additional operations. Acceptance: User Story 4 scenarios 1 through 3.
- **FR-007**: All six comment forms defined in User Story 3 MUST produce equivalent rows and column identities for table, view, incremental, and ephemeral materializations on initial and second runs. Acceptance: User Story 3 scenarios 1 through 5.
- **FR-008**: Embedding model text in a generated statement MUST preserve comment boundaries, including a final line comment without a terminating newline. Acceptance: User Story 3 scenarios 3 and 4.
- **FR-009**: Identity partitioning and already-supported partition transforms MUST preserve quoted column identity and nested-path boundaries across creation and metadata comparison. Acceptance: User Story 5 scenarios 1 through 3.
- **FR-010**: Invalid quoted partition expressions MUST fail with an explanation identifying the affected configuration before altering an existing target's schema or partition configuration. Acceptance: User Story 5 scenario 4.
- **FR-011**: Supported settings and partition expressions MUST retain their existing validation restrictions; correct escaping MUST NOT make previously unsupported options or transforms valid. Acceptance: unsupported settings and transforms continue to be rejected while valid punctuation-bearing inputs succeed.
- **FR-012**: Identifier behavior MUST remain consistent with supported shared adapter dependency versions, including versions that already escape embedded quote characters. Acceptance: User Story 1 scenario 5, with no duplicate escaping after a dependency change.
- **FR-013**: Simple names and values without special characters MUST retain their existing model results, stored metadata, and incremental behavior. Acceptance: uncommented, simple-name controls for each story.

### Key Entities *(include if feature involves data)*

- **Identifier**: A user-supplied object or column name, its embedded characters, applicable quote policy, and boundaries within any qualified name.
- **Text Setting**: A description, property key/value, writer option, or supported path whose text must retain its original meaning and characters.
- **Model Text**: The authored query and comments, together with its expected columns, rows, and materialization behavior.
- **Partition Expression**: An identity partition or already-supported transform, its column identity or nested path, and its recorded metadata.

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: Every valid identifier in the acceptance set resolves to the intended object or column with exact name preservation; zero cases exhibit duplicated escaping or merged/split name components.
- **SC-002**: All six comment forms succeed across four materialization types on initial and second runs, covering 48 combinations with results equal to their controls.
- **SC-003**: Every accepted description, property, and writer setting in the punctuation acceptance set retains its exact characters; zero cases become unintended control characters or additional operations.
- **SC-004**: Every valid quoted partition case records the intended column and transform, and every invalid case fails with a relevant configuration explanation while preserving the existing target's schema and partition configuration.
- **SC-005**: All simple-name controls and previously verified quote/comment regression cases retain their expected behavior across the supported dependency combinations selected for qualification.
- **SC-006**: Users can complete every valid acceptance scenario using ordinary supported configuration and authored model text, without adding extra escape layers or inserting a final newline solely to make a model run.

## Assumptions

- Scope is dbt-spark behavior discussed in this conversation: identifier quoting; quote, backtick, comma, and backslash handling in comments and text values; generated model settings; and quoted partition names. Azure publishing and unrelated adapter features are outside this feature.
- SQL and Python model types, streaming model configuration, metadata operations, and partition transforms are existing user-facing capabilities. This specification adds no new model language, connection method, option family, or transform.
- Raw identifier values are original names, not pre-escaped references. Quoted partition/configuration expressions are authored syntax and must be interpreted according to their existing supported grammar.
- Existing restrictions on property names and options still apply. Inputs described as supported must pass validation unrelated to escaping; this feature does not accept arbitrary configuration types.
- The previously verified removal of duplicate identifier escaping and the trailing-line-comment fix are part of the regression baseline. Remaining review findings are specification requirements, not claims that the feature is implemented.
- Supported dependency versions and parser settings remain those declared by the project; this feature does not broaden version support or introduce support for arbitrary parser modes. Qualification must include a supported shared adapter version with embedded-quote escaping.
- Live execution is required to establish quote semantics, stored metadata, and model results. Existing fast checks alone do not establish these outcomes.
- The project constitution is currently an unfilled template and supplies no adopted principles. Repository AGENTS.md instructions remain applicable, including real-database validation for behavior changes and a changelog entry for user-facing changes.
