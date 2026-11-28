------------------------------ MODULE speculor ------------------------------
EXTENDS Integers, FiniteSets, TLC

\* Good == {0} \*
\* Bad == {1, 2, 3}
\* Good == {0, 1} \*
\* Bad == {2, 3}
\* Good == {0, 1, 2, 3, 4, 5}
\* Bad == {6, 7, 8, 9}
\* Good == {0, 1, 2, 3}
\* Bad == {4, 5, 6}
\* Good == {0, 1, 2}
\* Bad == {3, 4, 5, 6}
Good == {0, 1, 2}
Bad == {3, 4}
\* Good == {0, 1, 3}
\* Bad == {2}
Nodes == Good \union Bad
f == Cardinality(Bad)
N == Cardinality(Good) + f
t == (N - 1) \div 3
Q == N - t\*f
mxR == 7 \*11
Rounds == 0..mxR \*1
ASSUME(N \geq 3 * t + 1 /\ 3 * (t + 1) + 1 > N /\ 2 * Q - N \geq t + 1) \*f
VARIABLES
\* @type: Int -> Int;
round,
\* @type: Int -> Int;
lastVoted, 
\* @type: Int -> Set(Int);
voted,
\* @type: Int -> Int;
preferred,
\* @type: Int -> Int;
highQc,
\* @type: Int -> Set({ r: Int, qc: { r: Int, id: Int }, id: Int });
blocks, 
\* @type: Int -> Set(Int);
timeouts, 
\* @type: Int -> { r: Int, qc: { r: Int, id: Int }, id: Int };
specVote, 
\* @type: Int -> Int -> { good: Int, bad: Int };
agg,
\* @type: Int -> Int -> Set(Int);
anc
vars == <<round, lastVoted, voted, preferred, highQc, blocks, timeouts, specVote, agg, anc>>

BlockNum == 1..2
Qc == [r: Rounds, id: BlockNum]
Block == [r: Rounds, qc: Qc, id: BlockNum]
genQc == [r |-> 0, id |-> 1] \*0?
genB == [r |-> 0, qc |-> genQc, id |-> 1]

TypeOK == 
/\ round \in [Good -> 1..mxR]
/\ lastVoted \in [Good -> Rounds] /\ voted \in [Good -> SUBSET Rounds]
/\ preferred \in [Good -> Rounds]
/\ highQc \in [Good -> Rounds]
/\ blocks \in [Rounds -> SUBSET Block] /\ timeouts \in [1..mxR -> SUBSET Good]
/\ specVote \in [Good -> Block]
/\ agg \in [1..mxR -> [BlockNum -> [good: 0..(N - f), bad: 0..2]]] \*0)0 1)f 2)good
/\ anc \in [Rounds -> [BlockNum -> SUBSET 1..(2 * (mxR + 1))]]

\* @type: ({ r: Int, qc: { r: Int, id: Int }, id: Int },
\*         { r: Int, qc: { r: Int, id: Int }, id: Int }) => Bool;
Ancestor(a, d) == (2 * a.r + a.id) \in anc[d.r][d.id]
\* Ancestor(a, d) == \/ a = d
\* \/ \E path \in [Rounds -> Block]: /\ path[0] = d /\ path[mxR] = a
\*    /\ \A i \in 0..(mxR - 1): \/ (/\ path[i] = a /\ path[i + 1] = a) \/ (\E par \in blocks[path[i].qc.r]: /\ par.id = path[i].qc.id /\ path[i + 1] = par)

\* RECURSIVE Ancestor(_, _)
\* Ancestor(a, d) == \/ a = d \/ (/\ a.r < d.r /\ \E par \in blocks[d.qc.r]: par.id = d.qc.id /\ Ancestor(a, par))

Assembled(r, id) == (IF r = 0 THEN Q ELSE (agg[r][id].good + (IF agg[r][id].bad # 0 THEN f ELSE 0))) \geq Q
Valid(qc) == IF qc = genQc THEN TRUE ELSE (agg[qc.r][qc.id].bad # 1 /\ Assembled(qc.r, qc.id))
ParentChain(qc) == /\ Valid(qc) /\ (qc = genQc \/ \E par \in blocks[qc.r]: par.id = qc.id /\ Valid(par.qc))
Tc(r) == ~(r = 0) /\ Cardinality(timeouts[r]) + f \geq Q
Max(x, y) == IF x > y THEN x ELSE y
Qcs(r) == IF r = 0 THEN {genQc} ELSE {[r |-> r, id |-> id] : id \in {x \in BlockNum: Assembled(r, x)}}

\* RoundQc == \A r \in 1..mxR: \A id, id1 \in BlockNum: Valid([r |-> r, id |-> id]) /\ Valid([r |-> r, id |-> id1]) => id = id1
\* @type: ({ r: Int, id: Int }, { r: Int, qc: { r: Int, id: Int }, id: Int }) => Bool;
B2ok(qc, b2) == b2.id = qc.id /\ b2.qc # genQc /\ Valid(b2.qc) /\ qc.r = b2.qc.r + 1 \*b1.r + 1 = b2.r
\* @type: ({ r: Int, qc: { r: Int, id: Int }, id: Int }, { r: Int, qc: { r: Int, id: Int }, id: Int }) => Bool;
B1ok(b2, b1) == b1.id = b2.qc.id /\ b1.qc # genQc /\ Valid(b1.qc) /\ b2.qc.r = b1.qc.r + 1 \*b0.r + 1 = b1.r
\* @type: ({ r: Int, qc: { r: Int, id: Int }, id: Int }, { r: Int, qc: { r: Int, id: Int }, id: Int }) => Bool;
B0ok(b1, b0) == b0.id = b1.qc.id /\ b0 # genB
\* Commit(qc) == /\ qc # genQc /\ Valid(qc) \*b0<-|qc0;b1|<-|qc1;b2|<-|qc2;b|
\* /\ \E b2 \in blocks[qc.r]: /\ B2ok(qc, b2) 
\*    /\ \E b1 \in blocks[b2.qc.r]: /\ B1ok(b2, b1) 
\*       /\ \E b0 \in blocks[b1.qc.r]: B0ok(b1, b0)
\* UpdateCommit(qc) == IF ~Commit(qc) THEN UNCHANGED committed
\* ELSE /\ \E b2 \in blocks[qc.r]: /\ B2ok(qc, b2) 
\*         /\ \E b1 \in blocks[b2.qc.r]: /\ B1ok(b2, b1) 
\*            /\ \E b0 \in blocks[b1.qc.r]: /\ B0ok(b1, b0) /\ committed' = committed \union {b0}

\* @type: ({ r: Int, qc: { r: Int, id: Int }, id: Int }) => Bool;
Committed(b0) == /\ Valid([r |-> b0.r, id |-> b0.id])
/\ \E b1 \in blocks[b0.r + 1]: /\ b1.qc.r = b0.r /\ b1.qc.id = b0.id /\ Valid([r |-> b1.r, id |-> b1.id])
   /\ \E b2 \in blocks[b1.r + 1]: /\ b2.qc.r = b1.r /\ b2.qc.id = b1.id /\ Valid([r |-> b2.r, id |-> b2.id])
NoFork == \A r \in 1..(mxR - 2): \A b \in blocks[r]: Committed(b) => \A r1 \in r..(mxR - 2): \A b1 \in blocks[r1]: (b # b1 /\ Committed(b1)) => Ancestor(b, b1)
\* NoFork == \A b, b1 \in committed: (b # b1 /\ b.r \leq b1.r) => Ancestor(b, b1)

(* valid qc and parent qc, update lock *)
Advance(n) == \E r \in 1..(mxR - 1): /\ r \geq round[n] 
/\ \/ \E qc \in Qcs(r): /\ Valid(qc) 
         /\ (\E par \in blocks[qc.r]: /\ par.id = qc.id /\ Valid(par.qc)
                                         /\ preferred' = [preferred EXCEPT ![n] = IF par.qc.r > @ THEN par.qc.r ELSE @])
         /\ highQc' = [highQc EXCEPT ![n] = IF qc.r > @ THEN qc.r ELSE @]
         /\ round' = [round EXCEPT ![n] = r + 1]
   \/ /\ Tc(r) /\ round' = [round EXCEPT ![n] = r + 1] /\ UNCHANGED <<preferred, highQc>>
/\ UNCHANGED <<lastVoted, voted, blocks, timeouts, specVote, agg, anc>>
(* not voted/timeouted, cleared speculative vote, greater round (and last voted), lock rule, parent chain, qc/tc r-1, advance if tc*)
Vote(n) == \E r \in 1..mxR: 
/\ r \notin voted[n] /\ n \notin timeouts[r] /\ specVote[n] = genB /\ r \geq round[n] /\ r > lastVoted[n]
/\ \E b \in blocks[r]:
   /\ ~Assembled(r, b.id)
   /\ (b.qc.r = r - 1 \/ Tc(r - 1))
   /\ preferred[n] \leq b.qc.r
   /\ (\/ (b.qc = genQc) \/ (\E par \in blocks[b.qc.r]: /\ par.id = b.qc.id /\ ParentChain(par.qc)))
   /\ specVote' = [specVote EXCEPT ![n] = IF Valid(b.qc) THEN b ELSE @] /\ voted' = [voted EXCEPT ![n] = voted[n] \union {r}] /\ agg' = [agg EXCEPT ![r][b.id].good = @ + 1]
   /\ round' = [round EXCEPT ![n] = IF (Tc(r - 1) /\ b.qc.r # r - 1) THEN r ELSE @]
/\ UNCHANGED <<preferred, highQc, blocks, timeouts, lastVoted, anc>>
(* Vote only when Q-f *)
BadVote == \E r \in 1..mxR: \E b \in blocks[r], v \in {1, 2}:
/\ agg[r][b.id].bad = 0 /\ agg[r][b.id].good \geq Q - f /\ ~Assembled(r, b.id) /\ agg' = [agg EXCEPT ![r][b.id].bad = v]
/\ UNCHANGED <<round, lastVoted, voted, preferred, highQc, blocks, timeouts, specVote, anc>>

GenerateProposal(r, qc) == /\ ~(\E b \in blocks[r]: b.id = 2) /\ LET id == IF blocks[r] = {} THEN 1 ELSE 2 b1 == [r |-> r, qc |-> qc, id |-> id] IN /\ blocks' = [blocks EXCEPT ![r] = @ \union {b1}] /\ anc' = [anc EXCEPT ![r][id] = {2 * r + id} \union anc[qc.r][qc.id]]
(* For larger round, not proposed, QC of r-1 or TC (advance round), valid qc not lower than own hqc *)
Propose(r) == LET n == r % N IN
/\ n \in Good /\ r \geq round[n] /\ blocks[r] = {}
/\ \/ /\ (\E qc \in Qcs(r - 1): GenerateProposal(r, qc)) /\ UNCHANGED <<round, lastVoted, voted, preferred, highQc, timeouts, specVote, agg>>
   \/ /\ Tc(r - 1)
      /\ \E r1 \in Rounds: /\ highQc[n] \leq r1 /\ r1 < r - 1
         /\ \E qc \in Qcs(r1): /\ Valid(qc) /\ GenerateProposal(r, qc) /\ round' = [round EXCEPT ![n] = r]
      /\ UNCHANGED <<lastVoted, voted, preferred, highQc, timeouts, specVote, agg>>
(*Max 2 blocks per round, must be tc if not r-1, preserve order (qc.r,qc.id) *)
BadPropose(r) == LET n == r % N IN /\ n \in Bad 
/\ \E r1 \in Rounds: /\ r1 < r /\ (r1 = r - 1 \/ Tc(r - 1)) 
   /\ \E qc \in Qcs(r1): /\ GenerateProposal(r, qc)
/\ UNCHANGED <<round, lastVoted, voted, preferred, highQc, timeouts, specVote, agg>>

Timeout(n) == /\ round[n] \in 1..(mxR - 1) /\ n \notin timeouts[round[n]] /\ ~Tc(round[n]) /\ timeouts' = [timeouts EXCEPT ![round[n]] = @ \union {n}]
/\ UNCHANGED <<round, lastVoted, voted, preferred, highQc, blocks, specVote, agg, anc>>
(* Speculative vote - only QC unverified and parent=Chain. If not valid, revert last voted. Clean previous voted if valid*)
Verify(n) == LET b == specVote[n] IN /\ b # genB
/\ (\/ (/\ ~Valid(b.qc) /\ (UNCHANGED <<round, preferred, highQc, lastVoted, voted>>))
    \/ (/\ Valid(b.qc) /\ (\/ (/\ b.qc = genQc /\ UNCHANGED <<preferred>>) \/ (\E par \in blocks[b.qc.r]: /\ par.id = b.qc.id /\ ParentChain(par.qc) /\ preferred' = [preferred EXCEPT ![n] = Max(par.qc.r, @)]))
        /\ highQc' = [highQc EXCEPT ![n] = Max(b.qc.r, @)] /\ round' = [round EXCEPT ![n] = Max(@, b.qc.r + 1)] 
        /\ lastVoted' = [lastVoted EXCEPT ![n] = b.r] /\ voted' = [voted EXCEPT ![n] = {r \in @: r > b.r}] ))
/\ specVote' = [specVote EXCEPT ![n] = genB]
/\ UNCHANGED <<blocks, timeouts, agg, anc>>

Init == /\ round = [n \in Good |-> 1] /\ lastVoted = [n \in Good |-> 0] /\ voted = [n \in Good |-> {}] /\ specVote = [n \in Good |-> genB] 
/\ highQc = [n \in Good |-> 0] /\ preferred = [n \in Good |-> 0] 
/\ blocks = [r \in Rounds |-> IF r = 0 THEN {genB} ELSE {}] /\ timeouts = [r \in 1..mxR |-> {}]
/\ agg = [r \in 1..mxR |-> [b \in BlockNum |-> [good |-> 0, bad |-> 0]]]
/\ anc = [r \in Rounds |-> [id \in BlockNum |-> IF r = 0 /\ id = 1 THEN {1} ELSE {}]]

Next == \/ (\E n \in Good: (Advance(n) \/ Vote(n) \/ Timeout(n) \/ Verify(n))) \/ (\E r \in 1..mxR: (Propose(r) \/ BadPropose(r)))
\/ BadVote

Spec == Init /\ [][Next]_vars
=============================================================================