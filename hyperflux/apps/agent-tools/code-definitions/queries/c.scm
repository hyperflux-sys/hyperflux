; Each pattern captures the name of a definition as @name, and all of it as its kind.
; In C, the name can be deep inside of a declarator, as in `int (*names[2])(void)`.
; Then the pattern captures @declarator, and `declared_name` finds the name. `macros`
; finds macros. Names that start with _ are only for conditions.

(function_definition declarator: (_) @declarator) @function
(type_definition declarator: (_) @declarator) @typedef
; Without a value it is a definition too, unless it says `extern`.
; The parser takes a `return` for a type where macros hide that it is in a function.
((declaration
  (storage_class_specifier)? @_storage
  type: (_) @_type
  declarator: (_) @declarator) @variable
  (#not-eq? @_storage "extern")
  (#not-eq? @_type "return"))

(struct_specifier name: (type_identifier) @name body: (_)) @struct
(union_specifier name: (type_identifier) @name body: (_)) @union
(enum_specifier name: (type_identifier) @name body: (_)) @enum
(enumerator name: (identifier) @name) @enumerator
