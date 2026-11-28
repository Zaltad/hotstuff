struct Block {
    qc, author, round, signature, hash #hash covers qc.votes as well
    parent=qc.hash
}

struct Vote {
    hash, round, author, signature
}

struct QC {
    hash, round, votes,
}

status = {Pending, #known block / QC, verification pending, in queue
Valid, #block verification succeeded (valid block), but parent status is not determined yet (can later transition to Invalid or Chain)
Invalid, #block or parent block is Invalid (terminal state)
Chain #all ancestor blocks are valid and the block is valid itself (terminal state)
}
obligations[parent: block|QC] = [child blocks]

def increaseLastVotedRound(target, b):
  lastVoted[target] = b
  lastVotedRound = max(lastVotedRound, target)

def updatePreferredRound(b1, b): #b1<-b2<-b
  if preferredRound < b1.round and status[b1] != Invalid and status[b] != Invalid: #tip and lock are not known to be invalid
    specLock = (b1, b)

def makeVote(b):
  if not(b.round > lastVotedRound and (b.qc.round + 1 == b.round or b.tc.round + 1 == b.round) and b.qc.round >= preferredRound):
    return
  if b.round in voted or round > b.round:
    return
  waitForVerifications(b.qc) #verify parent Chain
  if status[b.parent] == Invalid or status[b] == Invalid:
    return
  increaseLastVotedRound(b.round, b)
  voted[b.round] = b
  specVote = b
  return Vote(block)

def commit(b, child):
  if lastCommittedRound >= b.round:
    return
  #Check if block to commit and child block chains are valid
  match (status[b], status[child]):
    case (Invalid, _) | (_, Invalid): return
    case (Chain, Chain): pass
    case _:
      insertCommits(b, child)
      return
  #follow the chain until last committed block and commit blocks from lowest round to highest
  lastCommittedRound = b.round
  #prune bookkeeping variables

def updateHighQc(qc): # optimistic: unknown is OK
  if qc.round > lastCommittedRound:
    if not isQcInvalid(qc): #qc is not invalid and parent is not invalid
      if qc.round > highQc.round:
        highQc = qc
      insertHighQcs(qc)

def localTimeoutRound():
  #remove last voted (won't consider votes below) and votes candidates
  waitForVerifications(highQc)
  timeout = Timeout(highQc, round)
  increaseLastVotedRound(round, timeout)
  timer.reset()
  sealAndSendToMany(timeout)
  handleTimeout(timeout)

def handleVote(vote):
  if vote.round < round:
    return
  # Ensure the vote is well formed. Verify signatures immediately if author is blacklisted, return if not valid
  qcOpt = aggregator.addVote(vote) #Add the new vote to our aggregator and see if we have a quorum.
  sendToVerify(vote) #no QC or last missing vote (don't verify extra after QC is assembled)
  if qcOpt != None:
    processQc(qc)
    if name == leaderElector.getLeader(qc.round + 1):
      generateProposal(qc)

def handleTimeout(timeout):
  if timeout.round < round:
    return
  # Ensure the timeout is well formed. Verify signature (optionally, blacklist) and QC
  tcOpt = aggregator.addTimeout(timeout)
  setVerification(qc, valid)
  processQc(timeout.high_qc)
  if tcOpt != None:
    advanceRound(tc.round)
    sealAndSendToMany(tc)
    if name == leaderElector.getLeader(round):
      waitForVerifications(all) #verify every unverified item before proposing when initiated by TC
      generateProposal(tc)

def advanceRound(round, qcOpt):
  if round < self.round:
    return
  if qcOpt != None:
    if not (status[qc.hash] == Chain and status[qc] == Valid):
      return #can advance if QC is valid and parent block chain is valid
  timer.reset()
  self.round = round + 1
  # Cleanup the vote aggregator.

def generateProposal(tc, qcOpt):
  round = max(tc.round, qcOpt.round) + 1
  if proposed[round] or self.round > round:
    return
  send(ProposerMessage::Make(round, qc if qcOpt != None else highQc, tc))
  proposed.add(round)

def processQc(qc):
  advanceRound(qc.round, qc)
  updateHighQc(qc)

def processBlock(b):
  if name == sender:
    match status[b.qc]:
      case Pending | None | Valid:
        if status == Pending:
          addObligations(qc, b)
        #depends on parent (checked later), Valid to trigger update (own block is presumably valid, QC or invalid parent might invalidate it, otherwise it will turn to Chain)
        setVerification(b, Valid)
      case Invalid:
        setVerification(b, Invalid)
  #      b0 <- |qc0; b1| <- |qc1; block| / b0 <- |qc0; b1| <- |qc1; b2| <- |qc2; b|
  b0, b1, b2 = match synchronizer.getAncestors(b):
    case None:
      if status[b.parent] != Chain:
        addObligations(parent, b)
      return # resumed after ancestors arrived
  match status[b.parent]:
    case Invalid: setVerification(b, Invalid)
    case Valid | Pending: addObligations(b.parent, b)
    case Chain: #won't trigger through obligation, otherwise QC will trigger update or block will be verified
      if status[b] == Valid and status[b.qc] == Valid:
        setVerification(b, Chain)
  storeBlock(b)
  # Note that we commit blocks only if we have all its ancestors.
  if b0.round + 1 == b1.round and b1.round + 1 == b2.round:
    commit(b0, b)
  waitForSpeculation() #at most one unverified vote or lock outstanding
  updatePreferredRound(b1, b)
  if b.round < round:
    return
  if status[b] == Invalid:
    return
  vote(b)

def vote(b):
  if vote = makeVote(b):
    nextLeader = leaderElector.getLeader(b.round + 1)
    if nextLeader == name:
      handleVote(vote)
    else:
      send(nextLeader, vote)
    return True
  return False

def handleProposal(b):
  assert(b.author == leaderElector.getLeader(b.round))
  # Check the block is correctly formed.
  b.signature.verify()
  #verify QC inline instead of via pool when author is blacklisted
  if status[b] == None:
    sendToVerify(b)
    if isContradicting(qc):
      status[b] = Invalid
      return
    else:
      setVerification(b, Pending)
  processQc(b.qc)
  if b.tc:
    advanceRound(tc.round, None)
  # Let's see if we have the block's data. If we don't, the mempool will get it and then make us resume processing this block.
  processBlock(b)

def handleTc(tc):
  tc.verify()
  if tc.round < round:
    return
  advanceRound(tc.round, None)
  if name == leader(round):
    waitForVerifications(all)
    generateProposal(tc)

def verifiedVote(vote, valid):
  determined = aggregator.verifiedVote(vote, valid)
  if determined:
    setVerification(qc, status)
  if not valid:
    blacklist(vote.author, vote.round)

def verifiedBlock(b, qcOK, sender):
  statusOK = False
  if isContradicting(b.qc):
    blacklist(b.author)
  elif qcOK:
    statusOK = True
  if valid = qcOK:
    setVerification(b.qc, valid)
    #can reliably apply penalty only to QC assembled by block's author. Otherwise, honest node can use unverified QC
    if not valid and b.author == leader(b.qc.round + 1):
      sendToVerify(Forgery(b.qc, b.author))
  setVerification(b, statusOK)

def setVerification(dependent, status): #dependent - block or QC
  #if not terminal status
  match status:
    case Invalid:
      #rebundle block payload if own proposal
      resolveObligations(dependent, Invalid)
    case Valid | Chain:
      case b:
        if status == Valid:
          status[b] = Valid
        if status[b] == Valid and status[qc] == Valid and status[b.parent] == Chain:
          status[b] = Chain
          resolveObligations(b)
          advanceRound(b.qc.round, None)
      case qc:
        status[qc] = Valid
        resolveObligations(qc)
    while isQcInvalid(highQc):
      nextHighQc()
    tryCommit()
    nextbLock()
    while status[lastVoted[-1]] == Invalid: #nextLastVoted()
      lastVoted.pop()
      lastVotedRound = lastVoted[-1].round if lastVoted else round - 1

def isQcInvalid(qc):
  status[qc.hash] == Invalid or status[qc] == Invalid

def tryCommit():
  while len(commits):
    match (status[b], status[child]):
      case (Invalid, _) | (_, Invalid): commits.remove(b)
      case (Chain, Chain): commits.remove(b)
        commit(b, child)
      case _: return

def dispatchVerified(verified):
  match verified:
    ...
    Forgery(author, valid, invalid):
      blamedVoters = blame[author]
      for voter in invalid:
        if not blamedVoters.add(voter): blacklist(author, None)
      if not committee.forgeryThreshold(valid): blacklist(author, None)

def waitForVerifications(qc):
  #have parent block fully verified before voting
  #high QC parent block must be valid as well as QC
  condition = (matches!(status[highQc.hash], Chain | Valid | None) and status[highQc] == Valid) if qc == highQc else matches!(status[qc.hash], Invalid | Chain)
  while not condition:
    recv verified:
      dispatchVerified(verified)

def waitForSpeculation():
  settleSpeculation()
  while (specVote or specLock):
    dispatchVerified(recv verified); settleSpeculation()

def settleSpeculation():
  if specLock:
    if preferredRound >= b1.round: specLock = None
    else:
      match status[child]:
        case Chain: preferredRound = b1.round, specLock = None
        case Invalid: specLock = None
        case _ => pass
  if specVote:
    match status[specVote.hash]:
      case Chain: specVote = None
      case Invalid: specVote = None; nextLastVoted()

def isContradicting(qc):
    name in qc.votes and voted[qc.round] != qc.hash

def spawnVerifyPool():
  match verifiable:
    case Vote(vote): send(VerifiedVote { vote, valid: vote.signature.verify(vote.digest(), vote.author) })
    case Block(block): send(VerifiedBlock { block, qcOK: verifyBatch(block.qc.digest(), block.qc.votes) })
    case Forgery((qc, author)):
      for (author, signature) in qc.votes
        if signature.verify(digest, author): valid.push(author)
        else: invalid.push(author)
      send(VerifiedForgery { author, valid, invalid })